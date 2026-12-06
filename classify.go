package main

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Class is the published vocabulary. It is the product's whole public contract:
// a consumer that has never heard of a class still knows what to do with it,
// because unknown classes are defined to mean "fail over, do not retry, do not
// queue".
type Class string

const (
	ClassMaxInflight       Class = "max_inflight"
	ClassMemoryPressure    Class = "memory_pressure"
	ClassAdmissionCap      Class = "admission_capacity"
	ClassRateLimited       Class = "rate_limited"
	ClassEngineDraining    Class = "engine_draining"
	ClassPromptTooLarge    Class = "prompt_too_large"
	ClassModelAbsent       Class = "model_absent"
	ClassEngineUnavailable Class = "engine_unavailable"
	ClassInvalidRequest    Class = "invalid_request"
	ClassUpstreamError     Class = "upstream_error"
	// ClassUnauthorized is the only class the relay may raise about a state
	// rather than a fact about the request body: the engine never sees the
	// request, so it cannot answer for it. It is not dynamic — the same
	// credential fails identically on retry; the caller must change something.
	ClassUnauthorized Class = "unauthorized"
)

// KnownClasses is the set consumers may rely on.
var KnownClasses = []Class{
	ClassMaxInflight, ClassMemoryPressure, ClassAdmissionCap, ClassRateLimited,
	ClassEngineDraining, ClassPromptTooLarge, ClassModelAbsent,
	ClassEngineUnavailable, ClassInvalidRequest, ClassUpstreamError,
	ClassUnauthorized,
}

// Dynamic reports whether a class describes a momentary state (the engine is the
// authority and the condition may pass) as opposed to a static fact about the
// request or the deployment.
func (c Class) Dynamic() bool {
	switch c {
	case ClassMaxInflight, ClassMemoryPressure, ClassAdmissionCap,
		ClassRateLimited, ClassEngineDraining:
		return true
	}
	return false
}

// Status maps a class to the status the relay publishes. It is derived from the
// class, never copied from the engine, so a given class always looks the same to
// a consumer even if the engine's own status codes drift.
func (c Class) Status() int {
	switch c {
	case ClassMaxInflight, ClassRateLimited:
		return 429
	case ClassMemoryPressure, ClassAdmissionCap, ClassEngineDraining:
		return 503
	case ClassPromptTooLarge:
		return 413
	case ClassModelAbsent:
		return 404
	case ClassEngineUnavailable:
		return 502
	case ClassInvalidRequest:
		return 400
	case ClassUnauthorized:
		return 401
	}
	return 502
}

// engineCodes maps an engine error code (machine-readable, preferred) to a class.
var engineCodes = map[string]Class{
	"max_inflight_exceeded":         ClassMaxInflight,
	"max_inflight_per_key_exceeded": ClassRateLimited,
	"requests_per_second_exceeded":  ClassRateLimited,
	"memory_pressure":               ClassMemoryPressure,
	"admission_capacity_exceeded":   ClassAdmissionCap,
	"admission_rejected":            ClassAdmissionCap,
	"prompt_too_large":              ClassPromptTooLarge,
	"context_length_exceeded":       ClassPromptTooLarge,
	"model_not_found":               ClassModelAbsent,
	"engine_draining":               ClassEngineDraining,
	"server_shutting_down":          ClassEngineDraining,
}

// messagePhrases is the fallback for engines that send prose and no code. It is
// ordered: the first match wins. This table exists only because some upstreams
// cannot be changed; it is never the primary contract.
var messagePhrases = []struct {
	needle string
	class  Class
}{
	{"too many model requests in progress", ClassMaxInflight},
	{"max_inflight_exceeded", ClassMaxInflight},
	{"memory pressure", ClassMemoryPressure},
	{"out of memory", ClassMemoryPressure},
	{"admission_capacity_exceeded", ClassAdmissionCap},
	{"no free lanes", ClassAdmissionCap},
	{"prompt too large", ClassPromptTooLarge},
	{"prompt_too_large", ClassPromptTooLarge},
	{"context length", ClassPromptTooLarge},
	{"maximum context", ClassPromptTooLarge},
	{"draining", ClassEngineDraining},
	{"shutting down", ClassEngineDraining},
	{"model not found", ClassModelAbsent},
	{"does not exist", ClassModelAbsent},
}

// Classify derives a class from an upstream response.
//
// status is the upstream status; body is a bounded prefix of the body; retryAfter
// is the upstream Retry-After header if any. The return is the class and whether
// the upstream set Retry-After itself.
func Classify(status int, body []byte) Class {
	lower := strings.ToLower(string(body))

	// Machine-readable code first, whichever shape the engine uses.
	if code := extractCode(lower); code != "" {
		if c, ok := engineCodes[code]; ok {
			return c
		}
	}

	for _, p := range messagePhrases {
		if strings.Contains(lower, p.needle) {
			return p.class
		}
	}

	switch {
	case status == 413:
		return ClassPromptTooLarge
	case status == 404:
		return ClassModelAbsent
	case status == 429:
		// An unclassified 429 is still a "come back later" signal.
		return ClassRateLimited
	case status == 503:
		return ClassAdmissionCap
	case status == 400:
		return ClassInvalidRequest
	case status == 401, status == 403:
		// The relay strips the caller's credential and injects its own, so a
		// 401 from the engine is never the caller's fault: it is the relay's
		// upstream credential that is wrong, rotated or not mounted. Classing
		// it invalid_request made a relay->engine credential fault look like
		// every caller's bad body forever, and never tripped a breaker
		// (CUR-395 review, defect D1).
		return ClassUnauthorized
	}
	return ClassUpstreamError
}

// extractCode pulls an error code out of the common JSON shapes without a full
// unmarshal: the body is untrusted and possibly truncated mid-object.
func extractCode(lower string) string {
	for _, key := range []string{`"code":"`, `"code": "`, `"type":"`, `"type": "`} {
		i := strings.Index(lower, key)
		if i < 0 {
			continue
		}
		rest := lower[i+len(key):]
		if j := strings.IndexAny(rest, `",}`); j > 0 {
			return rest[:j]
		}
	}
	return ""
}

// RetryAfter computes an honest Retry-After, in seconds.
//
// The point of computing it rather than sending a constant: a 5k-token request
// and a 209k-token request wait very different amounts of time for the same
// queue depth, and a constant is wrong for almost every caller.
//
// When the source numbers are missing the result is a conservative small value
// from the fallback, never a promise the relay cannot keep.
func RetryAfter(c Class, snap Snapshot, promptTokens int, ceiling int) int {
	if ceiling <= 0 {
		ceiling = 120
	}

	var seconds float64
	switch c {
	case ClassMemoryPressure:
		// No useful estimate: the engine is shedding to reclaim bytes and
		// cannot say when. Small, honest, and clearly not a queue position.
		return clampInt(15, 1, ceiling)

	case ClassMaxInflight, ClassRateLimited, ClassAdmissionCap:
		lanes := snap.LanesTotal
		if lanes <= 0 {
			lanes = 1
		}
		// How many serialized rounds ahead of this caller the work sits.
		rounds := math.Ceil((snap.Waiting + 1) / lanes)
		service := snap.AvgRequestSeconds
		if service <= 0 {
			service = 30 // no history yet: one conservative round
		}
		seconds = rounds * service

		// Prefill for this specific request, when the rate is known.
		tps := snap.PrefillTokensPerSecond
		if promptTokens > 0 && tps > 0 {
			if prefill := float64(promptTokens) / tps; prefill > seconds {
				seconds = prefill
			}
		}

	case ClassEngineDraining:
		// A drain is bounded by in-flight work, not by the queue.
		running := snap.Running
		if running < 1 {
			running = 1
		}
		seconds = running * snap.AvgRequestSeconds
		if seconds <= 0 {
			return clampInt(30, 1, ceiling)
		}

	default:
		// Static classes are not retryable with a wait.
		return 0
	}

	if seconds < 1 {
		seconds = 1
	}
	return clampInt(int(math.Ceil(seconds)), 1, ceiling)
}

// ParseRetryAfter reads an upstream Retry-After header (delta-seconds or HTTP
// date). It returns 0 when absent or unparseable.
func ParseRetryAfter(h string) int {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if n, err := strconv.Atoi(h); err == nil && n >= 0 {
		return n
	}
	if t, err := http.ParseTime(h); err == nil {
		if d := time.Until(t); d > 0 {
			return int(math.Ceil(d.Seconds()))
		}
	}
	return 0
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
