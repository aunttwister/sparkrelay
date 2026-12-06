package main

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// realExposition is a verbatim slice of a TensorFold scrape, used to prove the
// profile maps the engine's ACTUAL metric names — including the two that differ
// from the obvious guess (`tensorfold:lanes`, and KV counters that carry a pool
// label).
const realExposition = `# HELP tensorfold:lanes Lanes the engine serves at once.
# TYPE tensorfold:lanes gauge
tensorfold:lanes 8
# HELP tensorfold:lanes_free Lanes with no admitted request.
tensorfold:lanes_free 8
tensorfold:requests_running 0
tensorfold:requests_waiting 0
tensorfold:requests_waiting_by_reason{reason="kv_pool"} 0
tensorfold:requests_waiting_by_reason{reason="engine_busy"} 0
tensorfold:kv_pool_capacity_tokens{pool="main"} 2158080
tensorfold:kv_pool_available_tokens{pool="main"} 2158080
tensorfold:prompt_tokens_total 1387834
tensorfold:request_prefill_seconds_sum 941.85075
tensorfold:request_latency_seconds_sum 5268.5
tensorfold:request_latency_seconds_count 195
tensorfold:request_refusals_total{reason="max_inflight_exceeded"} 346
tensorfold:request_refusals_total{reason="memory_pressure"} 0
tensorfold:request_failures_total{reason="prompt_too_large"} 0
tensorfold:device_memory_bytes 1.13e+11
`

func TestApplyEngineMapsRealMetricNames(t *testing.T) {
	cfg := Config{Adapter: "auto", SampleInterval: time.Second, MemoryGuard: "unknown"}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := NewSampler(cfg, log)

	samples, err := ParseMetrics(strings.NewReader(realExposition), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	p := DetectProfile(samples)
	if p.Name != "tensorfold" {
		t.Fatalf("adapter = %s, want tensorfold", p.Name)
	}
	s.applyEngine(samples, p)
	snap := s.Snapshot()

	if !snap.HasEngine {
		t.Fatal("engine should be marked seen")
	}
	if snap.LanesTotal != 8 {
		t.Errorf("lanes total = %v, want 8", snap.LanesTotal)
	}
	if snap.LanesFree != 8 {
		t.Errorf("lanes free = %v, want 8", snap.LanesFree)
	}
	if snap.KVCapacity != 2158080 {
		t.Errorf("kv capacity = %v", snap.KVCapacity)
	}
	if snap.KVAvailable != 2158080 {
		t.Errorf("kv available = %v", snap.KVAvailable)
	}
	if _, ok := snap.WaitingByReason["kv_pool"]; !ok {
		t.Error("waiting_by_reason must be populated even when zero")
	}
	if snap.Refusals["max_inflight_exceeded"] != 346 {
		t.Errorf("refusals = %v", snap.Refusals["max_inflight_exceeded"])
	}
	if snap.AvgRequestSeconds < 26 || snap.AvgRequestSeconds > 28 {
		t.Errorf("avg request seconds = %v, want ~27", snap.AvgRequestSeconds)
	}
}

// Between requests the counters do not move, so the instantaneous rate is
// undefined. The relay must still report a usable number rather than null.
func TestPrefillFallsBackToLifetimeAverage(t *testing.T) {
	cfg := Config{Adapter: "auto", SampleInterval: time.Second}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := NewSampler(cfg, log)

	samples, _ := ParseMetrics(strings.NewReader(realExposition), 1<<20)
	s.applyEngine(samples, DetectProfile(samples))
	s.applyEngine(samples, DetectProfile(samples)) // second identical scrape

	snap := s.Snapshot()
	if snap.PrefillTokensPerSecond <= 0 {
		t.Fatalf("prefill rate must not be null when counters exist, got %v", snap.PrefillTokensPerSecond)
	}
	want := 1387834.0 / 941.85075
	if diff := snap.PrefillTokensPerSecond - want; diff > 1 || diff < -1 {
		t.Errorf("prefill = %v, want ~%v", snap.PrefillTokensPerSecond, want)
	}
}

func TestPrefillUsesDeltaWhenTrafficFlows(t *testing.T) {
	cfg := Config{Adapter: "auto", SampleInterval: time.Second}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := NewSampler(cfg, log)

	samples, _ := ParseMetrics(strings.NewReader(realExposition), 1<<20)
	p := DetectProfile(samples)
	s.applyEngine(samples, p)

	// 1000 more tokens in 2 more prefill seconds == 500 tok/s right now.
	bumped := strings.Replace(realExposition, "tensorfold:prompt_tokens_total 1387834",
		"tensorfold:prompt_tokens_total 1388834", 1)
	bumped = strings.Replace(bumped, "tensorfold:request_prefill_seconds_sum 941.85075",
		"tensorfold:request_prefill_seconds_sum 943.85075", 1)
	samples2, _ := ParseMetrics(strings.NewReader(bumped), 1<<20)
	s.applyEngine(samples2, p)

	snap := s.Snapshot()
	if snap.PrefillTokensPerSecond < 499 || snap.PrefillTokensPerSecond > 501 {
		t.Errorf("delta rate = %v, want 500", snap.PrefillTokensPerSecond)
	}
}

func TestCounterResetDoesNotProduceNegativeRate(t *testing.T) {
	cfg := Config{Adapter: "auto", SampleInterval: time.Second}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := NewSampler(cfg, log)

	samples, _ := ParseMetrics(strings.NewReader(realExposition), 1<<20)
	p := DetectProfile(samples)
	s.applyEngine(samples, p)

	// Engine restarted: counters went backwards.
	reset := strings.Replace(realExposition, "tensorfold:prompt_tokens_total 1387834",
		"tensorfold:prompt_tokens_total 100", 1)
	samples2, _ := ParseMetrics(strings.NewReader(reset), 1<<20)
	s.applyEngine(samples2, p)

	if rate := s.Snapshot().PrefillTokensPerSecond; rate < 0 {
		t.Errorf("a counter reset must never yield a negative rate, got %v", rate)
	}
}
