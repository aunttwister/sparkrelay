package main

import (
	"testing"
	"time"
)

func TestEstimatedWaitUsesQueueAndServiceTime(t *testing.T) {
	// A free lane with nothing queued and no recent admission refusal is a
	// measured zero, not an unknown.
	free := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 8, LanesFree: 3,
		Waiting: 0, AvgRequestSeconds: 30}
	if got := estimatedWait(free); got == nil || *got != 0 {
		t.Fatalf("free lane: want 0, got %v", got)
	}

	// 9 waiting over 8 lanes = 2 rounds of the measured 30 s service time.
	busy := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 8, LanesFree: 0,
		Waiting: 9, AvgRequestSeconds: 30}
	if got := estimatedWait(busy); got == nil || *got != 60 {
		t.Fatalf("9 waiting over 8 lanes: want 60, got %v", got)
	}

	// Unreachable engine is unknown, never zero: a caller must not read
	// "nothing to wait for" out of a relay that cannot see the engine.
	if got := estimatedWait(Snapshot{}); got != nil {
		t.Fatalf("unreachable engine: want nil, got %v", *got)
	}

	// No measured service time yet: null, because a fabricated 30 s would be
	// indistinguishable from a measurement.
	cold := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 8, LanesFree: 0, Waiting: 2}
	if got := estimatedWait(cold); got != nil {
		t.Fatalf("no service time: want nil, got %v", *got)
	}
}

func TestEstimatedWaitBelievesTheGateThatRefusedNotTheLaneGauge(t *testing.T) {
	// Measured 2026-12-07 on the Spark: --max-inflight 4 with 8 lanes, two of
	// six concurrent streams refused 429 while the engine reported 8 of 8 lanes
	// free. A zero here would tell a caller "no wait" and hand it the very
	// refusal this endpoint exists to avoid.
	tight := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 8, LanesFree: 8,
		Waiting: 0, AvgRequestSeconds: 2.6, AdmissionRefusalAt: time.Now()}
	if got := estimatedWait(tight); got == nil || *got != 2.6 {
		t.Fatalf("recent admission refusal with free lanes: want one service time, got %v", got)
	}

	// The same snapshot with the refusal aged out is a true zero: the gate has
	// not refused anything for a while, so nothing is ahead of this caller.
	calm := tight
	calm.AdmissionRefusalAt = time.Now().Add(-2 * admissionWindow)
	if got := estimatedWait(calm); got == nil || *got != 0 {
		t.Fatalf("aged refusal: want 0, got %v", got)
	}
}

func TestAdmissionClassesAreTheOnesWorthWaiting(t *testing.T) {
	for _, c := range []string{"max_inflight_exceeded", "admission_capacity_exceeded",
		"engine_busy", "requests_per_second_exceeded", "max_inflight_per_key_exceeded"} {
		if !isAdmissionClass(c) {
			t.Fatalf("%q must count as admission pressure", c)
		}
	}
	// Refusals that waiting cannot fix: the body is wrong, the model is absent,
	// or the engine is under memory pressure and a queue makes it worse.
	for _, c := range []string{"memory_pressure", "invalid_request", "model_absent",
		"prompt_too_large", "engine_unavailable", "upstream_error"} {
		if isAdmissionClass(c) {
			t.Fatalf("%q must not count as admission pressure", c)
		}
	}
}
