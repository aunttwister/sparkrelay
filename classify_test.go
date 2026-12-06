package main

import (
	"net/http"
	"strconv"
	"testing"
)

func TestClassifyFromCode(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   Class
	}{
		{429, `{"error":{"code":"max_inflight_exceeded","message":"too many"}}`, ClassMaxInflight},
		{503, `{"error":{"code":"memory_pressure","message":"low on memory"}}`, ClassMemoryPressure},
		{503, `{"error":{"code":"admission_capacity_exceeded"}}`, ClassAdmissionCap},
		{429, `{"error":{"code":"requests_per_second_exceeded"}}`, ClassRateLimited},
		{413, `{"error":{"code":"prompt_too_large"}}`, ClassPromptTooLarge},
		{404, `{"error":{"code":"model_not_found"}}`, ClassModelAbsent},
		{503, `{"error":{"code":"engine_draining"}}`, ClassEngineDraining},
		// Code wins over status: a 503 that names max_inflight is a capacity
		// signal, not a health signal.
		{503, `{"error":{"code":"max_inflight_exceeded"}}`, ClassMaxInflight},
	}
	for _, c := range cases {
		if got := Classify(c.status, []byte(c.body)); got != c.want {
			t.Errorf("Classify(%d, %s) = %s, want %s", c.status, c.body, got, c.want)
		}
	}
}

func TestClassifyFromProse(t *testing.T) {
	// The fallback exists only for engines that cannot emit codes.
	body := `{"error":{"message":"Too many model requests in progress, try later"}}`
	if got := Classify(429, []byte(body)); got != ClassMaxInflight {
		t.Errorf("prose max_inflight: got %s", got)
	}
	body = `{"error":{"message":"Request declined: memory pressure critical"}}`
	if got := Classify(503, []byte(body)); got != ClassMemoryPressure {
		t.Errorf("prose memory_pressure: got %s", got)
	}
}

func TestClassifyStatusFallback(t *testing.T) {
	cases := []struct {
		status int
		want   Class
	}{
		{413, ClassPromptTooLarge},
		{404, ClassModelAbsent},
		{429, ClassRateLimited},
		{503, ClassAdmissionCap},
		{400, ClassInvalidRequest},
		{401, ClassUnauthorized},
		{403, ClassUnauthorized},
		{500, ClassUpstreamError},
	}
	for _, c := range cases {
		if got := Classify(c.status, []byte(`{}`)); got != c.want {
			t.Errorf("Classify(%d) = %s, want %s", c.status, got, c.want)
		}
	}
}

// An engine 401 is the relay's own upstream credential, not the caller's body:
// the caller credential never reaches the engine. It must never be published as
// invalid_request (CUR-395 review D1).
func TestEngine401IsOurCredentialNotTheCallersBody(t *testing.T) {
	body := []byte(`{"error":{"message":"invalid api key"}}`)
	if got := Classify(401, body); got != ClassUnauthorized {
		t.Fatalf("engine 401 classed %s, want %s", got, ClassUnauthorized)
	}
	if Classify(401, nil) != ClassUnauthorized {
		t.Fatal("empty-bodied 401 must still be unauthorized")
	}
}

func TestEveryClassHasStatus(t *testing.T) {
	for _, c := range KnownClasses {
		if s := c.Status(); s < 400 || s > 599 {
			t.Errorf("%s has non-error status %d", c, s)
		}
	}
	// Static classes must never be advertised as dynamic, and vice versa.
	for _, c := range []Class{ClassMemoryPressure, ClassMaxInflight, ClassAdmissionCap, ClassRateLimited, ClassEngineDraining} {
		if !c.Dynamic() {
			t.Errorf("%s must be dynamic", c)
		}
	}
	for _, c := range []Class{ClassPromptTooLarge, ClassModelAbsent, ClassEngineUnavailable, ClassInvalidRequest} {
		if c.Dynamic() {
			t.Errorf("%s must not be dynamic", c)
		}
	}
}

func TestRetryAfterScalesWithQueue(t *testing.T) {
	snap := Snapshot{
		HasEngine: true, HasLanes: true, LanesTotal: 4, Waiting: 8,
		AvgRequestSeconds: 30, PrefillTokensPerSecond: 800,
	}

	short := RetryAfter(ClassMaxInflight, snap, 5000, 300)
	long := RetryAfter(ClassMaxInflight, snap, 209000, 300)

	if short <= 0 || long <= 0 {
		t.Fatalf("retry-after must be positive: short=%d long=%d", short, long)
	}
	if long <= short {
		t.Errorf("a 209k-token request must wait longer than a 5k one: %d vs %d", long, short)
	}
}

func TestRetryAfterCeiling(t *testing.T) {
	snap := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 1, Waiting: 1000, AvgRequestSeconds: 600}
	if got := RetryAfter(ClassMaxInflight, snap, 0, 60); got != 60 {
		t.Errorf("ceiling not applied: got %d", got)
	}
}

func TestRetryAfterMemoryIsNotAQueue(t *testing.T) {
	// Memory pressure is a shedding state: a queue position would be a lie.
	snap := Snapshot{HasEngine: true, HasLanes: true, LanesTotal: 4, Waiting: 50, AvgRequestSeconds: 300}
	got := RetryAfter(ClassMemoryPressure, snap, 100000, 300)
	if got > 60 {
		t.Errorf("memory pressure must not report a queue-derived wait, got %d", got)
	}
}

func TestRetryAfterStaticClassesAreZero(t *testing.T) {
	snap := Snapshot{HasEngine: true}
	for _, c := range []Class{ClassModelAbsent, ClassPromptTooLarge, ClassInvalidRequest} {
		if got := RetryAfter(c, snap, 1000, 120); got != 0 {
			t.Errorf("%s must not carry a Retry-After, got %d", c, got)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	if got := ParseRetryAfter("15"); got != 15 {
		t.Errorf("delta seconds: got %d", got)
	}
	if got := ParseRetryAfter(""); got != 0 {
		t.Errorf("empty: got %d", got)
	}
	if got := ParseRetryAfter("not-a-date"); got != 0 {
		t.Errorf("garbage: got %d", got)
	}
}

func TestClamp(t *testing.T) {
	if clampInt(5, 1, 10) != 5 || clampInt(0, 1, 10) != 1 || clampInt(99, 1, 10) != 10 {
		t.Error("clampInt is wrong")
	}
}

var _ = http.StatusOK
var _ = strconv.Itoa
