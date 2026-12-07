package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const testKey = "test-key-0123456789abcdef"

func keyedConfig(keys ...string) func(*Config) {
	return func(c *Config) {
		for _, k := range keys {
			c.ClientKeys = append(c.ClientKeys, ClientKey{Key: k})
		}
	}
}

// echoBackend answers 200 and records the credential headers it was given, so a
// test can assert what the engine would actually have seen.
func echoBackend(seen *http.Header) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if seen != nil {
			*seen = r.Header.Clone()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
}

func post(t *testing.T, r *Relay, header string, value string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	if header != "" {
		req.Header.Set(header, value)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestPresentedToken(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{"bearer", map[string]string{"Authorization": "Bearer abc"}, "abc"},
		{"bearer lowercase scheme", map[string]string{"Authorization": "bearer abc"}, "abc"},
		{"bearer padded", map[string]string{"Authorization": "Bearer  abc "}, "abc"},
		{"x-api-key", map[string]string{"X-Api-Key": "abc"}, "abc"},
		{"basic is not a credential", map[string]string{"Authorization": "Basic dXNlcjpwYXNz"}, ""},
		{"empty bearer", map[string]string{"Authorization": "Bearer "}, ""},
		{"none", map[string]string{}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/x", nil)
			for k, v := range c.headers {
				req.Header.Set(k, v)
			}
			if got := PresentedToken(req); got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

func TestAuthenticatorDeduplicatesAndFlagsShortKeys(t *testing.T) {
	a := NewAuthenticator([]string{testKey, testKey, "   ", "short"})
	if a.Count() != 2 {
		t.Fatalf("count = %d, want 2 (one duplicate and one blank must collapse)", a.Count())
	}
	if len(a.ShortKeys()) != 1 || a.ShortKeys()[0] != 5 {
		t.Errorf("short keys = %v, want [5]", a.ShortKeys())
	}
	if !a.Enabled() {
		t.Error("authenticator should be enabled")
	}
	if NewAuthenticator(nil).Enabled() {
		t.Error("no keys must mean no gate")
	}
}

func TestValidKeyInEitherHeaderShape(t *testing.T) {
	for _, h := range []string{"Authorization", "X-Api-Key"} {
		t.Run(h, func(t *testing.T) {
			value := testKey
			if h == "Authorization" {
				value = "Bearer " + testKey
			}
			r, _ := newTestRelay(t, echoBackend(nil), keyedConfig(testKey))
			rec := post(t, r, h, value)
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d, want 200; body %s", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get(HeaderRefusal); got != "" {
				t.Errorf("success must carry no refusal, got %q", got)
			}
		})
	}
}

func TestMissingOrWrongKeyIsRefusedWithoutTouchingTheEngine(t *testing.T) {
	var hits atomic.Int64
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	r, _ := newTestRelay(t, backend, keyedConfig(testKey))

	for _, c := range []struct {
		name, header, value string
	}{
		{"absent", "", ""},
		{"wrong bearer", "Authorization", "Bearer nope-not-the-key-000000"},
		{"wrong x-api-key", "X-Api-Key", "nope-not-the-key-000000"},
		{"right prefix wrong tail", "Authorization", "Bearer " + testKey[:len(testKey)-1] + "z"},
		{"basic scheme", "Authorization", "Basic " + testKey},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := post(t, r, c.header, c.value)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status %d, want 401", rec.Code)
			}
			if got := rec.Header().Get(HeaderRefusal); got != string(ClassUnauthorized) {
				t.Errorf("refusal header = %q, want %q", got, ClassUnauthorized)
			}
			if got := rec.Header().Get(HeaderOrigin); got != "relay" {
				t.Errorf("origin = %q, want relay", got)
			}
			if got := rec.Header().Get("WWW-Authenticate"); !strings.Contains(got, "sparkrelay") {
				t.Errorf("missing challenge, got %q", got)
			}
			if !strings.Contains(rec.Body.String(), `"code":"unauthorized"`) {
				t.Errorf("body must carry the code: %s", rec.Body.String())
			}
			// A refusal must not leak the presented credential back.
			if strings.Contains(rec.Body.String(), testKey) {
				t.Error("response echoes the configured key")
			}
		})
	}
	if hits.Load() != 0 {
		t.Errorf("engine was called %d times by unauthenticated requests, want 0", hits.Load())
	}
}

func TestHealthzStaysPublicWithKeysConfigured(t *testing.T) {
	r, _ := newTestRelay(t, echoBackend(nil), keyedConfig(testKey))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK && rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), `"auth":"off"`) {
		t.Errorf("healthz should report the gate as on: %s", rec.Body.String())
	}
}

func TestReadEndpointsArePublicByDefaultAndProtectable(t *testing.T) {
	open, _ := newTestRelay(t, echoBackend(nil), keyedConfig(testKey))
	// 503 is the correct answer for a relay that has not sampled the engine yet
	// (no scrape has happened in this test); the assertion here is only that the
	// gate did not answer instead.
	rec := httptest.NewRecorder()
	open.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/capacity", nil))
	if rec.Code == http.StatusUnauthorized {
		t.Errorf("capacity should be public by default, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	open.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code == http.StatusUnauthorized {
		t.Errorf("metrics should be public by default, got %d", rec.Code)
	}

	closed, _ := newTestRelay(t, echoBackend(nil), func(c *Config) {
		c.ClientKeys = []ClientKey{{Key: testKey}}
		c.ProtectRead = true
	})
	rec = httptest.NewRecorder()
	closed.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/capacity", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("protected capacity should be 401, got %d", rec.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/capacity", nil)
	req.Header.Set("Authorization", "Bearer "+testKey)
	rec = httptest.NewRecorder()
	closed.ServeHTTP(rec, req)
	if rec.Code == http.StatusUnauthorized || rec.Code == http.StatusForbidden {
		t.Errorf("protected capacity with a valid key should be served, got %d", rec.Code)
	}
}

func TestCallerCredentialNeverReachesTheEngine(t *testing.T) {
	var seen http.Header
	r, _ := newTestRelay(t, echoBackend(&seen), func(c *Config) {
		c.ClientKeys = []ClientKey{{Key: testKey}}
		c.APIKey = "upstream-engine-key"
	})
	rec := post(t, r, "X-Api-Key", testKey)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if got := seen.Get("X-Api-Key"); got != "" {
		t.Errorf("caller x-api-key reached the engine: %q", got)
	}
	if got := seen.Get("Authorization"); got != "Bearer upstream-engine-key" {
		t.Errorf("engine credential = %q, want the relay's own", got)
	}
}

func TestCallerCredentialStrippedEvenWithoutAnUpstreamKey(t *testing.T) {
	var seen http.Header
	r, _ := newTestRelay(t, echoBackend(&seen), keyedConfig(testKey))
	rec := post(t, r, "Authorization", "Bearer "+testKey)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if got := seen.Get("Authorization"); got != "" {
		t.Errorf("relay key leaked upstream: %q", got)
	}
}

func TestPassthroughPreservedWhenAuthIsOff(t *testing.T) {
	var seen http.Header
	r, _ := newTestRelay(t, echoBackend(&seen), nil)
	rec := post(t, r, "Authorization", "Bearer engine-key-abc")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if got := seen.Get("Authorization"); got != "Bearer engine-key-abc" {
		t.Errorf("with auth off the caller's credential should pass through, got %q", got)
	}
}

func TestAuthFailuresAreCounted(t *testing.T) {
	r, _ := newTestRelay(t, echoBackend(nil), keyedConfig(testKey))
	for i := 0; i < 3; i++ {
		post(t, r, "", "")
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, "sparkrelay_auth_failures_total 3") {
		t.Errorf("metrics missing failure count:\n%s", body)
	}
	if !strings.Contains(body, "sparkrelay_auth_keys 1") {
		t.Errorf("metrics missing key count:\n%s", body)
	}
	if !strings.Contains(body, `sparkrelay_refusals_total{class="unauthorized"} 3`) {
		t.Errorf("unauthorized refusals not counted:\n%s", body)
	}
}

func TestUnauthorizedIsNotDynamic(t *testing.T) {
	// Static: the same credential fails identically on retry, so a consumer must
	// not queue it. That is what Dynamic()=false tells them.
	if ClassUnauthorized.Dynamic() {
		t.Error("unauthorized must not be dynamic")
	}
	if ClassUnauthorized.Status() != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", ClassUnauthorized.Status())
	}
}

func TestModelCatalogueIsReadableWithoutAKey(t *testing.T) {
	var hits atomic.Int64
	backend := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[]}`))
	})
	r, _ := newTestRelay(t, backend, keyedConfig(testKey))

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("GET /v1/models should be readable without a key, got %d", rec.Code)
	}
	if hits.Load() != 1 {
		t.Errorf("GET /v1/models should have reached the engine once, got %d", hits.Load())
	}

	// A completion on the same path shape must not ride along. POST /v1/models
	// is not a catalogue read, and it must still be gated.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/models", strings.NewReader(`{}`))
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("POST /v1/models must stay gated, got %d", rec.Code)
	}

	// --protect-read closes the catalogue too.
	closed, _ := newTestRelay(t, backend, func(c *Config) {
		c.ClientKeys = []ClientKey{{Key: testKey}}
		c.ProtectRead = true
	})
	rec = httptest.NewRecorder()
	closed.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("protected catalogue should be 401, got %d", rec.Code)
	}
}
