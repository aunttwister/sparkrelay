package main

import (
	"math"
	"testing"
)

// The measurements below are the live ones from the Spark on 2026-12-07, which
// are the reason this file exists: mean 2.3 s, but 25 of 26 requests took up to
// 5 s. A budget built on the mean gave up early and failed over.
func tensorFoldLatencyHistogram() []Sample {
	bounds := []struct {
		le    string
		count float64
	}{
		{"0.01", 0}, {"0.05", 0}, {"0.1", 0}, {"0.25", 5}, {"0.5", 11},
		{"1", 11}, {"2.5", 12}, {"5", 25}, {"10", 26}, {"30", 26},
		{"60", 26}, {"120", 26}, {"300", 26}, {"+Inf", 26},
	}
	out := make([]Sample, 0, len(bounds)+1)
	for _, b := range bounds {
		out = append(out, Sample{
			Name:   "tensorfold:request_latency_seconds_bucket",
			Labels: map[string]string{"le": b.le},
			Value:  b.count,
		})
	}
	return append(out, Sample{Name: "tensorfold:request_latency_seconds_count", Value: 26})
}

func TestP90OfTheRealHistogramIsLongerThanTheMean(t *testing.T) {
	samples := tensorFoldLatencyHistogram()
	names := []string{"tensorfold:request_latency_seconds"}
	p50, ok := histogramQuantile(samples, names, 0.5)
	if !ok {
		t.Fatal("p50 must be computable from a complete histogram")
	}
	p90, ok := histogramQuantile(samples, names, 0.9)
	if !ok {
		t.Fatal("p90 must be computable from a complete histogram")
	}
	mean := 60.017105 / 26

	// p50 lands inside [2.5, 5): rank 13 of 26, 12 below 2.5.
	if p50 < 2.5 || p50 > 5 {
		t.Fatalf("p50 out of the containing bucket: %v", p50)
	}
	// p90 = rank 23.4, inside [2.5, 5) where counts run 12..25.
	if p90 < 4.0 || p90 > 5.0 {
		t.Fatalf("p90 should sit near the top of the 5 s bucket, got %v", p90)
	}
	if p90 <= mean*1.5 {
		t.Fatalf("the tail must be visibly longer than the mean: p90=%v mean=%v", p90, mean)
	}
}

func TestQuantileRefusesIncompleteHistograms(t *testing.T) {
	// No +Inf bucket: the total is unprovable, so the answer is unknown.
	noInf := []Sample{
		{Name: "h_bucket", Labels: map[string]string{"le": "1"}, Value: 4},
		{Name: "h_count", Value: 4},
	}
	if _, ok := histogramQuantile(noInf, []string{"h"}, 0.9); ok {
		t.Fatal("a histogram without +Inf must not answer")
	}
	// Empty.
	if _, ok := histogramQuantile([]Sample{{Name: "h_count", Value: 0}}, []string{"h"}, 0.9); ok {
		t.Fatal("an empty histogram must not answer")
	}
	// Non-monotonic counts cannot be a cumulative histogram.
	bad := []Sample{
		{Name: "h_bucket", Labels: map[string]string{"le": "1"}, Value: 9},
		{Name: "h_bucket", Labels: map[string]string{"le": "+Inf"}, Value: 3},
		{Name: "h_count", Value: 9},
	}
	if _, ok := histogramQuantile(bad, []string{"h"}, 0.9); ok {
		t.Fatal("a non-monotonic histogram must not answer")
	}
	// A single-bucket histogram is valid: everything is at or below the bound.
	one := []Sample{
		{Name: "h_bucket", Labels: map[string]string{"le": "+Inf"}, Value: 5},
		{Name: "h_count", Value: 5},
	}
	if v, ok := histogramQuantile(one, []string{"h"}, 0.9); ok {
		if !math.IsInf(v, 0) && v != 0 {
			t.Fatalf("unexpected %v", v)
		}
	}
}

func TestEstimateWaitsOnTheTailNotTheMean(t *testing.T) {
	snap := Snapshot{
		HasEngine: true, HasLanes: true, LanesTotal: 8, LanesFree: 0,
		AvgRequestSeconds: 2.3, ServiceSecondsP90: 4.8,
	}
	got := estimatedWait(snap)
	if got == nil || *got != 4.8 {
		t.Fatalf("the estimate must use the p90 when it is measured, got %v", got)
	}
	// Without a measured tail the mean is still the best available answer.
	snap.ServiceSecondsP90 = 0
	if got := estimatedWait(snap); got == nil || *got != 2.3 {
		t.Fatalf("fallback to the mean: got %v", got)
	}
}
