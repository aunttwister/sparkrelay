package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func testConfig(backend string) Config {
	return Config{
		Backend:        backend,
		Adapter:        "auto",
		SampleInterval: time.Second,
		MaxBodyBytes:   8 << 20,
		RetryAfterMax:  120,
		MemoryGuard:    "unknown",
	}
}

func newTestRelay(t *testing.T, backend http.Handler, mutate func(*Config)) (*Relay, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	cfg := testConfig(srv.URL)
	if mutate != nil {
		mutate(&cfg)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := NewRelay(cfg, NewSampler(cfg, log), log)
	if err != nil {
		t.Fatal(err)
	}
	return r, srv
}

func TestSuccessIsByteIdentical(t *testing.T) {
	const payload = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, payload)
	})

	r, _ := newTestRelay(t, backend, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if rec.Body.String() != payload {
		t.Errorf("body changed:\n got %q\nwant %q", rec.Body.String(), payload)
	}
	// A successful response carries no refusal vocabulary.
	if got := rec.Header().Get(HeaderRefusal); got != "" {
		t.Errorf("success must not carry X-SparkRelay-Refusal, got %q", got)
	}
	if rec.Header().Get(HeaderVersion) == "" {
		t.Error("version header missing")
	}
}

func TestTranslatesBusyRefusal(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"code":"max_inflight_exceeded","message":"too many model requests in progress"}}`)
	})

	r, _ := newTestRelay(t, backend, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d", rec.Code)
	}
	if got := rec.Header().Get(HeaderRefusal); got != string(ClassMaxInflight) {
		t.Errorf("class = %q", got)
	}
	if got := rec.Header().Get(HeaderRefusalDynamic); got != "true" {
		t.Errorf("dynamic = %q", got)
	}
	ra := rec.Header().Get("Retry-After")
	if ra == "" || ra == "0" {
		t.Errorf("Retry-After must be set and positive, got %q", ra)
	}
	// The engine's body must survive verbatim: the relay adds, it does not rewrite.
	if !strings.Contains(rec.Body.String(), "max_inflight_exceeded") {
		t.Errorf("body lost: %q", rec.Body.String())
	}
}

func TestMemoryPressureStays503(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"code":"memory_pressure"}}`)
	})
	r, _ := newTestRelay(t, backend, nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/completions",
		strings.NewReader(`{"model":"m"}`)))

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get(HeaderRefusal); got != string(ClassMemoryPressure) {
		t.Errorf("class = %q", got)
	}
}

func TestUpstreamRetryAfterIsPreserved(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "15")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"code":"max_inflight_exceeded"}}`)
	})
	r, _ := newTestRelay(t, backend, nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/completions",
		strings.NewReader(`{"model":"m"}`)))

	if got := rec.Header().Get("Retry-After"); got != "15" {
		t.Errorf("engine Retry-After must be preserved, got %q", got)
	}
}

// The prefill-aware Retry-After must actually reach the wire: a big prompt
// behind a busy engine waits longer than a small one, which is the whole reason
// the relay computes the value instead of sending a constant. This asserts the
// ingress->modifyResponse wiring, not just the arithmetic in RetryAfter.
func TestRetryAfterScalesWithThisRequestsPrefill(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"max_inflight_exceeded","message":"too many in progress"}}`))
	})
	r, _ := newTestRelay(t, backend, nil)

	r.sampler.mu.Lock()
	r.sampler.snap = Snapshot{
		At: time.Now(), Engine: "tensorfold", HasEngine: true,
		HasLanes: true, LanesTotal: 8, LanesFree: 0,
		Waiting:                4,
		AvgRequestSeconds:      30,
		PrefillTokensPerSecond: 1000, // a 40k-token prompt needs 40 s of prefill
		Refusals:               map[string]float64{"max_inflight_exceeded": 1},
	}
	r.sampler.mu.Unlock()

	send := func(body string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec.Code)
		}
		n, err := strconv.Atoi(rec.Header().Get("Retry-After"))
		if err != nil {
			t.Fatalf("Retry-After = %q: %v", rec.Header().Get("Retry-After"), err)
		}
		return n
	}

	// A real preflight-passing body: served model, prompt padded to a size that
	// changes the estimate materially.
	pad := strings.Repeat("x", 120_000)
	small := send(`{"model":"GLM-5.3-Flash-EXL3","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`)
	large := send(`{"model":"GLM-5.3-Flash-EXL3","max_tokens":8,"messages":[{"role":"user","content":"` + pad + `"}]}`)

	if large <= small {
		t.Fatalf("Retry-After did not scale with prompt size: small=%d large=%d", small, large)
	}
	t.Logf("Retry-After small=%ds large=%ds", small, large)
}

func TestDeadBackendFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // now nothing is listening

	cfg := testConfig(url)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := NewRelay(cfg, NewSampler(cfg, log), log)
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/completions",
		strings.NewReader(`{"model":"m"}`)))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	if got := rec.Header().Get(HeaderRefusal); got != string(ClassEngineUnavailable) {
		t.Errorf("class = %q", got)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
}

func TestPreflightRefusesUnknownModel(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("upstream must not be called for a provably absent model")
		w.WriteHeader(http.StatusOK)
	})
	r, _ := newTestRelay(t, backend, nil)
	r.sampler.models = map[string]bool{"served-model": true}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"nope","messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if got := rec.Header().Get(HeaderRefusal); got != string(ClassModelAbsent) {
		t.Errorf("class = %q", got)
	}
}

func TestPreflightAllowsServedModel(t *testing.T) {
	called := false
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	r, _ := newTestRelay(t, backend, nil)
	r.sampler.models = map[string]bool{"served-model": true}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"served-model"}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if !called {
		t.Error("served model must reach the engine")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d", rec.Code)
	}
}

func TestPreflightMaxTokensCap(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("upstream must not be called when the cap is exceeded")
	})
	r, _ := newTestRelay(t, backend, func(c *Config) { c.MaxTokensCap = 4096 })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","max_tokens":8192}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if got := rec.Header().Get(HeaderRefusal); got != string(ClassInvalidRequest) {
		t.Errorf("class = %q", got)
	}
}

func TestPreflightFailsOpenOnUnparseableBody(t *testing.T) {
	called := false
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	r, _ := newTestRelay(t, backend, nil)
	r.sampler.models = map[string]bool{"served-model": true}

	// A multi-megabyte prompt truncated at the inspection limit decodes as
	// invalid JSON. The relay must pass it through, never reject it.
	big := strings.Repeat("x", 2<<20)
	body := `{"model":"served-model","messages":[{"role":"user","content":"` + big + `"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if !called {
		t.Error("an unreadable body must fail open, not be refused")
	}
}

func TestPreflightBodyIsForwardedIntact(t *testing.T) {
	var seen string
	backend := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		seen = string(b)
		w.WriteHeader(http.StatusOK)
	})
	r, _ := newTestRelay(t, backend, nil)
	r.sampler.models = map[string]bool{"served-model": true}

	body := `{"model":"served-model","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)

	if seen != body {
		t.Errorf("body must be forwarded byte-identically\n got %q\nwant %q", seen, body)
	}
}

func TestCapacityPayload(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})
	r, _ := newTestRelay(t, backend, func(c *Config) { c.MemoryGuard = "off" })

	r.sampler.mu.Lock()
	r.sampler.snap = Snapshot{
		At:                     time.Now(),
		Engine:                 "tensorfold",
		HasEngine:              true,
		Running:                3,
		Waiting:                1,
		HasLanes:               true,
		LanesTotal:             8,
		LanesFree:              5,
		HasKV:                  true,
		KVAvailable:            1.2e6,
		KVCapacity:             2.0e6,
		PrefillTokensPerSecond: 812.5,
		AvgRequestSeconds:      41,
		Refusals:               map[string]float64{"max_inflight_exceeded": 177},
		Failures:               map[string]float64{},
	}
	r.sampler.mu.Unlock()

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/capacity", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if got["memory_guard_declared"] != "off" {
		t.Errorf("memory_guard_declared = %v", got["memory_guard_declared"])
	}
	// Declared "off" while the engine records pressure refusals: the two fields
	// exist precisely so this drift is visible.
	if got["memory_pressure_observed"] != float64(0) {
		t.Errorf("memory_pressure_observed = %v, want 0 on a reachable engine with no pressure refusals",
			got["memory_pressure_observed"])
	}
	engine, ok := got["engine"].(map[string]any)
	if !ok {
		t.Fatal("engine block missing")
	}
	if engine["adapter"] != "tensorfold" {
		t.Errorf("adapter = %v", engine["adapter"])
	}
	if got["host"] != nil {
		t.Errorf("host must be null when no exporter is configured, got %v", got["host"])
	}
}

func TestCapacityUnknownIsNullNotZero(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})
	r, _ := newTestRelay(t, backend, nil)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/capacity", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("unavailable capacity must not claim 200, got %d", rec.Code)
	}
	var got map[string]any
	json.Unmarshal(rec.Body.Bytes(), &got)
	if got["engine"] != nil {
		t.Error("engine must be null when the engine was never scraped")
	}
	if got["warning"] == nil {
		t.Error("unavailable capacity must explain itself")
	}
}

func TestHealthz(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})
	r, _ := newTestRelay(t, backend, nil)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no snapshot yet must report unhealthy, got %d", rec.Code)
	}

	r.sampler.mu.Lock()
	r.sampler.snap.HasEngine = true
	r.sampler.snap.At = time.Now()
	r.sampler.mu.Unlock()

	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("fresh snapshot must report healthy, got %d", rec.Code)
	}
}

func TestSelfMetricsExposeClasses(t *testing.T) {
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"code":"max_inflight_exceeded"}}`)
	})
	r, _ := newTestRelay(t, backend, nil)
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/completions",
		strings.NewReader(`{"model":"m"}`)))

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `sparkrelay_refusals_total{class="max_inflight"} 1`) {
		t.Errorf("counter missing:\n%s", rec.Body.String())
	}
}
