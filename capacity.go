package main

import (
	"encoding/json"
	"math"
	"net/http"
	"time"
)

// capacityPayload is GET /v1/capacity: what a caller needs to estimate a wait
// instead of guessing one.
//
// Unknown values are null, never zero. A zero would read as "nothing available"
// and would make a caller refuse work the engine would happily accept.
type capacityPayload struct {
	OK     bool        `json:"ok"`
	Relay  relayInfo   `json:"relay"`
	Engine *engineInfo `json:"engine"`
	Host   *hostInfo   `json:"host"`
	// MemoryGuardDeclared is what the operator TOLD the relay at startup
	// (--memory-guard). It is a declaration, not an observation: a relay
	// started with --memory-guard=armed keeps saying "armed" after the
	// engine's governor has been switched off underneath it. Kept only so a
	// caller can see the declaration it must not trust.
	MemoryGuardDeclared string `json:"memory_guard_declared"`
	// MemoryPressureObserved is the governor actually refusing requests,
	// read from the engine's own refusal counter. Null when unknown (engine
	// unreachable), never zero: a zero would claim "measured, no pressure"
	// when nothing was measured.
	MemoryPressureObserved *float64 `json:"memory_pressure_observed"`
	// EstimatedWaitS is how long a request arriving NOW would wait for a
	// lane, from the engine's own queue depth and measured service time.
	// Null when the engine is unreachable or has never served a request.
	//
	// This exists so a caller stops guessing: LCP's admission pool had to
	// invent a retry interval, and the one number the engine can actually
	// justify is this one. It carries no prompt size — a caller that knows
	// its own prompt can still ask for the class-specific value in
	// X-SparkRelay-Retry-After on a real refusal.
	EstimatedWaitS *float64 `json:"estimated_wait_seconds"`
	Warning        string   `json:"warning,omitempty"`
}

// estimatedWait is the queue's own estimate: work ahead, divided by lanes,
// times the measured service time.
//
// The order of the checks is the whole design:
//
//  1. nothing queued and the admission gate has not refused anything recently
//     -> 0. That is a measurement ("nothing ahead"), not an unknown.
//  2. something queued -> rounds x measured service time.
//  3. nothing queued but the gate REFUSED a request in the last few seconds ->
//     one service time: the slot this caller wants is held by work in flight.
//
// 3 exists because the lane gauge lies about what binds. Measured on the Spark
// 2026-12-07: with --max-inflight 4 and 8 lanes, two of six concurrent streams
// were refused 429 while the engine reported 8 of 8 lanes free. A caller told
// "0, a lane is free" would not wait, send anyway, and be refused — which is
// exactly the failover this endpoint exists to avoid.
func estimatedWait(snap Snapshot) *float64 {
	if !snap.HasEngine || !snap.HasLanes {
		return nil
	}
	service := serviceTime(snap)

	if snap.Waiting > 0 {
		if service <= 0 {
			return nil // never served: no measured service time to build on
		}
		lanes := snap.LanesTotal
		if lanes <= 0 {
			lanes = 1
		}
		rounds := math.Ceil(snap.Waiting / lanes)
		if rounds < 1 {
			rounds = 1
		}
		return ptr(round1(rounds * service))
	}

	if !snap.AdmissionRefusalAt.IsZero() && time.Since(snap.AdmissionRefusalAt) < admissionWindow {
		if service <= 0 {
			return nil
		}
		return ptr(round1(service))
	}

	if snap.LanesFree > 0 {
		return ptr(0.0)
	}
	if service <= 0 {
		return nil
	}
	return ptr(round1(service))
}

// serviceTime is how long one slot is held, for the purpose of budgeting a wait.
// The histogram's p90 wins over the mean whenever it has been measured; the mean
// is the fallback for an engine that publishes only sums and counts.
func serviceTime(snap Snapshot) float64 {
	if snap.ServiceSecondsP90 > 0 {
		return snap.ServiceSecondsP90
	}
	return snap.AvgRequestSeconds
}

// admissionWindow is how long a refusal at the admission gate keeps counting as
// "the gate is closed right now". Longer than one scrape interval (a rise is
// only visible once per scrape) and shorter than a caller's patience.
const admissionWindow = 15 * time.Second

type relayInfo struct {
	Version      string  `json:"version"`
	SnapshotAgeS float64 `json:"snapshot_age_seconds"`
}

type engineInfo struct {
	Adapter           string     `json:"adapter"`
	Running           *float64   `json:"running"`
	Waiting           *float64   `json:"waiting"`
	Lanes             *lanesInfo `json:"lanes"`
	KV                *kvInfo    `json:"kv"`
	PrefillTPS        *float64   `json:"prefill_tokens_per_second"`
	AvgRequestSeconds *float64   `json:"avg_request_seconds"`
	// ServiceSecondsP90 is the tail of the engine's own latency histogram.
	// Prefer it to the mean when budgeting a wait: the mean is shorter than the
	// slot a waiting caller actually needs.
	ServiceSecondsP90 *float64           `json:"service_seconds_p90"`
	Refusals          map[string]float64 `json:"refusals"`
	Failures          map[string]float64 `json:"failures,omitempty"`
	WaitingByReason   map[string]float64 `json:"waiting_by_reason,omitempty"`
}

type lanesInfo struct {
	Total *float64 `json:"total"`
	Free  *float64 `json:"free"`
}

type kvInfo struct {
	AvailableTokens *float64 `json:"available_tokens"`
	CapacityTokens  *float64 `json:"capacity_tokens"`
}

type hostInfo struct {
	MemAvailableBytes *float64 `json:"mem_available_bytes"`
	MemTotalBytes     *float64 `json:"mem_total_bytes"`
	MemAvailableRatio *float64 `json:"mem_available_ratio"`
	SwapFreeBytes     *float64 `json:"swap_free_bytes"`
	Source            string   `json:"source"`
}

func (r *Relay) capacity(w http.ResponseWriter, req *http.Request) {
	snap := r.sampler.Snapshot()

	out := capacityPayload{
		OK: snap.HasEngine,
		Relay: relayInfo{
			Version:      Version,
			SnapshotAgeS: round1(time.Since(snap.At).Seconds()),
		},
		MemoryGuardDeclared: r.cfg.MemoryGuard,
	}

	out.EstimatedWaitS = estimatedWait(snap)

	if snap.HasEngine {
		// Observed, not declared: the engine's own counter for the native
		// memory governor refusing work. Absent counter means "no refusal
		// recorded", which on a reachable engine is a measured zero.
		v := snap.Refusals["memory_pressure"]
		out.MemoryPressureObserved = ptr(v)

		e := &engineInfo{
			Adapter:         snap.Engine,
			Running:         ptr(snap.Running),
			Waiting:         ptr(snap.Waiting),
			Refusals:        snap.Refusals,
			Failures:        snap.Failures,
			WaitingByReason: snap.WaitingByReason,
		}
		if snap.HasLanes {
			e.Lanes = &lanesInfo{Total: ptr(snap.LanesTotal), Free: ptr(snap.LanesFree)}
		}
		if snap.HasKV {
			e.KV = &kvInfo{AvailableTokens: ptr(snap.KVAvailable), CapacityTokens: ptr(snap.KVCapacity)}
		}
		if snap.PrefillTokensPerSecond > 0 {
			e.PrefillTPS = ptr(snap.PrefillTokensPerSecond)
		}
		if snap.AvgRequestSeconds > 0 {
			e.AvgRequestSeconds = ptr(snap.AvgRequestSeconds)
		}
		if snap.ServiceSecondsP90 > 0 {
			e.ServiceSecondsP90 = ptr(round1(snap.ServiceSecondsP90))
		}
		out.Engine = e
	} else {
		out.Warning = "engine metrics are not reachable; capacity is unknown, not zero"
	}

	if snap.HasHost {
		out.Host = &hostInfo{
			MemAvailableBytes: ptr(snap.HostMemAvail),
			MemTotalBytes:     ptr(snap.HostMemTotal),
			MemAvailableRatio: ptr(snap.HostMemRatio),
			SwapFreeBytes:     ptr(snap.HostSwapFree),
			Source:            "exporter",
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderVersion, Version)
	w.Header().Set("Cache-Control", "no-store")
	if !snap.HasEngine {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(out)
}

func ptr(v float64) *float64 { return &v }

func round1(v float64) float64 {
	return float64(int(v*10+0.5)) / 10
}
