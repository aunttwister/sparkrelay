package main

// This file is the only place that knows any engine's metric names. Everything
// else in the relay reads a Snapshot. Adding an engine means adding a Profile,
// not touching the proxy, the classifier or the capacity endpoint.

// Profile maps the fields the relay cares about onto one engine's exposition
// names. A field with an empty spec is simply unavailable for that engine, and
// /v1/capacity reports it as null rather than guessing.
type Profile struct {
	// Name is what the relay reports as its adapter.
	Name string

	// Detectors are metric-family prefixes that identify this engine in a
	// scrape. auto-detection picks the profile with the most matches.
	Detectors []string

	Running       []string // gauge: requests being served now
	Waiting       []string // gauge: requests queued by the engine
	LanesTotal    []string // gauge: engine's admission/concurrency limit
	LanesFree     []string // gauge: slots free right now
	KVAvail       []string // gauge: KV cache tokens available
	KVCapacity    []string // gauge: KV cache tokens total
	PrefillTokens []string // counter: prompt tokens processed
	PrefillSecs   []string // counter: seconds spent in prefill
	LatencySum    []string // counter: request latency seconds, sum
	LatencyCount  []string // counter: request latency seconds, count
	// LatencyBuckets names the histogram whose cumulative buckets carry the
	// request-latency distribution. The mean cannot answer "how long is a slot
	// held in the tail", and the tail is what a waiting caller must budget for.
	LatencyBuckets  []string
	Refusals        string // counter with a reason label
	Failures        string // counter with a reason label
	WaitingByReason string // gauge with a reason label
}

// Profiles is the registry. Order matters only for tie-breaking in auto mode.
var Profiles = []Profile{
	{
		Name:      "tensorfold",
		Detectors: []string{"tensorfold:requests_running", "tensorfold:device_memory_bytes"},
		Running:   []string{"tensorfold:requests_running", "tensorfold:num_requests_running"},
		Waiting:   []string{"tensorfold:requests_waiting", "tensorfold:num_requests_waiting"},
		LanesTotal: []string{
			"tensorfold:lanes",
			"tensorfold:lanes_total",
			"tensorfold:admission_lanes_total",
			"tensorfold:max_inflight",
		},
		LanesFree:       []string{"tensorfold:lanes_free", "tensorfold:admission_lanes_free"},
		KVAvail:         []string{"tensorfold:kv_pool_available_tokens"},
		KVCapacity:      []string{"tensorfold:kv_pool_capacity_tokens"},
		PrefillTokens:   []string{"tensorfold:prompt_tokens_total"},
		PrefillSecs:     []string{"tensorfold:request_prefill_seconds_sum", "tensorfold:prefill_busy_seconds_total"},
		LatencySum:      []string{"tensorfold:request_latency_seconds_sum", "tensorfold:e2e_request_latency_seconds_sum"},
		LatencyCount:    []string{"tensorfold:request_latency_seconds_count", "tensorfold:e2e_request_latency_seconds_count"},
		LatencyBuckets:  []string{"tensorfold:e2e_request_latency_seconds", "tensorfold:request_latency_seconds"},
		WaitingByReason: "tensorfold:requests_waiting_by_reason",
		Refusals:        "tensorfold:request_refusals_total",
		Failures:        "tensorfold:request_failures_total",
	},
	{
		Name:           "vllm",
		Detectors:      []string{"vllm:num_requests_running", "vllm:gpu_cache_usage_perc"},
		Running:        []string{"vllm:num_requests_running"},
		Waiting:        []string{"vllm:num_requests_waiting"},
		PrefillTokens:  []string{"vllm:prompt_tokens_total"},
		PrefillSecs:    []string{"vllm:request_prefill_time_seconds_sum"},
		LatencySum:     []string{"vllm:e2e_request_latency_seconds_sum"},
		LatencyCount:   []string{"vllm:e2e_request_latency_seconds_count"},
		LatencyBuckets: []string{"vllm:e2e_request_latency_seconds"},
		Refusals:       "vllm:request_refusals_total",
	},
	{
		// Anything else: the relay still classifies refusals from response
		// bodies and still proxies correctly. It simply has no capacity view,
		// which /v1/capacity says out loud.
		Name:      "openai",
		Detectors: []string{"http_requests_total"},
	},
}

// ProfileByName returns a profile by name.
func ProfileByName(name string) (Profile, bool) {
	for _, p := range Profiles {
		if p.Name == name {
			return p, true
		}
	}
	return Profile{}, false
}

// DetectProfile picks the profile whose detector families appear in the scrape.
// Ties are broken by registry order; no match falls back to openai.
func DetectProfile(samples []Sample) Profile {
	best := Profile{}
	bestHits := 0
	for _, p := range Profiles {
		hits := 0
		for _, d := range p.Detectors {
			for _, s := range samples {
				if s.Name == d {
					hits++
					break
				}
			}
		}
		if hits > bestHits {
			best, bestHits = p, hits
		}
	}
	if bestHits == 0 {
		if p, ok := ProfileByName("openai"); ok {
			return p
		}
	}
	return best
}
