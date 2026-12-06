package main

import (
	"encoding/json"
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
	Warning                string   `json:"warning,omitempty"`
}

type relayInfo struct {
	Version      string  `json:"version"`
	SnapshotAgeS float64 `json:"snapshot_age_seconds"`
}

type engineInfo struct {
	Adapter           string             `json:"adapter"`
	Running           *float64           `json:"running"`
	Waiting           *float64           `json:"waiting"`
	Lanes             *lanesInfo         `json:"lanes"`
	KV                *kvInfo            `json:"kv"`
	PrefillTPS        *float64           `json:"prefill_tokens_per_second"`
	AvgRequestSeconds *float64           `json:"avg_request_seconds"`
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
