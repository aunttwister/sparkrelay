package main

import (
	"strings"
	"testing"
)

const sampleExposition = `# HELP tensorfold:requests_running Requests being served.
# TYPE tensorfold:requests_running gauge
tensorfold:requests_running 3
tensorfold:requests_waiting 0
tensorfold:lanes_total 8
tensorfold:lanes_free 5
tensorfold:kv_pool_available_tokens 1.2e+06
tensorfold:prompt_tokens_total 123456
tensorfold:request_prefill_seconds_sum 654.5
tensorfold:request_latency_seconds_sum 9000
tensorfold:request_latency_seconds_count 120
tensorfold:request_refusals_total{reason="max_inflight_exceeded"} 177
tensorfold:request_refusals_total{reason="memory_pressure"} 0
tensorfold:request_failures_total{reason="prompt_too_large"} 2
tensorfold:request_refusals_total{reason="reason_with,\"quotes\""} 1
`

func TestParseMetrics(t *testing.T) {
	samples, err := ParseMetrics(strings.NewReader(sampleExposition), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 13 {
		t.Fatalf("expected 13 samples, got %d", len(samples))
	}

	if v, ok := firstValue(samples, "tensorfold:requests_running"); !ok || v != 3 {
		t.Errorf("requests_running = %v, %v", v, ok)
	}
	if v, ok := firstValue(samples, "tensorfold:kv_pool_available_tokens"); !ok || v != 1200000 {
		t.Errorf("kv tokens = %v, %v", v, ok)
	}

	refusals := SumByLabel(samples, "tensorfold:request_refusals_total", "reason")
	if refusals["max_inflight_exceeded"] != 177 {
		t.Errorf("max_inflight_exceeded = %v", refusals["max_inflight_exceeded"])
	}
	if _, ok := refusals["memory_pressure"]; !ok {
		t.Error("a zero-valued reason must still be present")
	}
}

func TestParseMetricsEscapedLabels(t *testing.T) {
	line := `m{reason="a,\"b\"",other="x"} 1`
	s, ok := parseLine(line)
	if !ok {
		t.Fatal("line rejected")
	}
	if s.Label("reason") != `a,"b"` {
		t.Errorf("label unescaping: %q", s.Label("reason"))
	}
	if s.Label("other") != "x" {
		t.Errorf("second label: %q", s.Label("other"))
	}
}

func TestParseMetricsToleratesGarbage(t *testing.T) {
	in := "garbage line without value\n\n# comment\nok_metric 1\n{broken 2\n"
	samples, _ := ParseMetrics(strings.NewReader(in), 1<<20)
	if len(samples) != 1 || samples[0].Name != "ok_metric" {
		t.Fatalf("expected only the valid sample, got %+v", samples)
	}
}

func TestDetectProfile(t *testing.T) {
	samples, _ := ParseMetrics(strings.NewReader(sampleExposition), 1<<20)
	if p := DetectProfile(samples); p.Name != "tensorfold" {
		t.Errorf("detected %s, want tensorfold", p.Name)
	}

	vllm := `vllm:num_requests_running 2
vllm:num_requests_waiting 1
`
	s2, _ := ParseMetrics(strings.NewReader(vllm), 1<<20)
	if p := DetectProfile(s2); p.Name != "vllm" {
		t.Errorf("detected %s, want vllm", p.Name)
	}

	if p := DetectProfile(nil); p.Name != "openai" {
		t.Errorf("empty scrape must fall back to openai, got %s", p.Name)
	}
}

func TestProfileByName(t *testing.T) {
	if _, ok := ProfileByName("tensorfold"); !ok {
		t.Error("tensorfold missing")
	}
	if _, ok := ProfileByName("nope"); ok {
		t.Error("unknown profile resolved")
	}
}
