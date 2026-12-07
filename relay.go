package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Published header names. These ARE the public contract, so they are defined
// once here and never written as literals: the product is sparkRelay, and a
// hardware name must never leak into a header a consumer depends on.
const (
	HeaderRefusal        = "X-SparkRelay-Refusal"
	HeaderRefusalDynamic = "X-SparkRelay-Refusal-Dynamic"
	HeaderVersion        = "X-SparkRelay-Version"
	// HeaderOrigin says WHO decided a refusal, which matters because a caller
	// retries an engine refusal and reports a relay refusal: they have different
	// owners and different fixes.
	HeaderOrigin = "X-SparkRelay-Origin"
)

// Relay is the HTTP surface: the proxy, the capacity endpoint, and the relay's
// own metrics.
type Relay struct {
	cfg     Config
	sampler *Sampler
	log     *slog.Logger
	proxy   *httputil.ReverseProxy
	backend *url.URL

	auth *Authenticator

	refusals      sync.Map // Class -> *int64
	authFails     atomic.Int64
	lastAuthLog   atomic.Int64
	inflight      atomic.Int64
	requests      atomic.Int64
	upstreamFails atomic.Int64
	preflightHits atomic.Int64

	// consumer is the set of caller names seen, with request counts. A relay
	// shared by several consumers needs this to answer "who is this load?" —
	// without it a single misbehaving client is indistinguishable from general
	// volume, and a revoke has to hit everyone.
	consumers sync.Map // string -> *int64
}

// NewRelay builds the handler.
func NewRelay(cfg Config, sampler *Sampler, log *slog.Logger) (*Relay, error) {
	target, err := url.Parse(cfg.Backend)
	if err != nil {
		return nil, fmt.Errorf("parse backend: %w", err)
	}

	r := &Relay{
		cfg:     cfg,
		sampler: sampler,
		log:     log,
		backend: target,
		auth:    NewAuthenticatorWithLabels(cfg.ClientKeys),
	}

	r.proxy = &httputil.ReverseProxy{
		// -1 disables buffering: token streams must reach the caller as they
		// are produced, not when the response completes.
		FlushInterval:  -1,
		Rewrite:        r.rewrite,
		ModifyResponse: r.modifyResponse,
		ErrorHandler:   r.errorHandler,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
			// No overall request timeout: a completion may legitimately take
			// many minutes, and cutting it off would corrupt the stream.
			DisableCompression: true, // keep SSE byte-identical
		},
	}
	return r, nil
}

func (r *Relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	// The liveness probe is always public: a gate that cannot be health-checked
	// without a credential is a gate that gets its credential put everywhere.
	if req.URL.Path == "/healthz" {
		r.healthz(w)
		return
	}

	// A model catalogue is not an inference call: it carries no credential and
	// no cost, and callers legitimately read it to discover what exists (LCP's
	// model-identity poller does exactly this, without a key). Completions are
	// never in this set.
	readOnly := req.URL.Path == "/metrics" || req.URL.Path == "/v1/capacity" ||
		(req.Method == http.MethodGet && req.URL.Path == "/v1/models")
	// The consumer name, once known, rides the request so refusals and the
	// access log can name who was refused rather than only that someone was.
	consumer := "anonymous"
	if r.auth.Enabled() && (!readOnly || r.cfg.ProtectRead) {
		label, ok := r.auth.Identify(req)
		if !ok {
			r.unauthorized(w, req)
			return
		}
		if label != "" {
			consumer = label
		}
	}

	switch req.URL.Path {
	case "/metrics":
		r.selfMetrics(w)
		return
	case "/v1/capacity":
		r.capacity(w, req)
		return
	}

	r.requests.Add(1)
	r.countConsumer(consumer)
	req = req.WithContext(context.WithValue(req.Context(), ctxConsumer, consumer))

	if class, detail, ok := r.preflight(req); !ok {
		r.refuse(w, class, detail, nil)
		return
	}

	// Remember the request's size so a refusal's Retry-After can scale with
	// this request's own prefill instead of with the queue alone. It is an
	// estimate and is only ever used to choose a wait, never to refuse.
	if req.ContentLength > 0 {
		req = req.WithContext(context.WithValue(
			req.Context(), ctxPromptTokens, estimatePromptTokens(req.ContentLength)))
	}

	r.inflight.Add(1)
	defer r.inflight.Add(-1)
	r.proxy.ServeHTTP(w, req)
}

func (r *Relay) rewrite(pr *httputil.ProxyRequest) {
	pr.SetURL(r.backend)
	pr.Out.Host = r.backend.Host
	pr.SetXForwarded()

	// A caller credential authenticates the caller to THIS relay. Forwarding it
	// would give the engine a key it cannot revoke and would put two credentials
	// on one request for the engine to choose between. So: strip, then inject
	// the relay's own upstream credential if it has one.
	if r.auth.Enabled() || r.cfg.APIKey != "" {
		pr.Out.Header.Del("Authorization")
		pr.Out.Header.Del("X-Api-Key")
	}
	if r.cfg.APIKey != "" {
		pr.Out.Header.Set("Authorization", "Bearer "+r.cfg.APIKey)
	}
	pr.Out.Header.Set(HeaderVersion, Version)
}

// modifyResponse is where translation happens. It is deliberately narrow: on a
// success it does not touch the body at all, so a healthy completion is
// byte-identical to talking to the engine directly.
func (r *Relay) modifyResponse(resp *http.Response) error {
	resp.Header.Set(HeaderVersion, Version)

	if resp.StatusCode < 400 {
		return nil
	}

	const maxErrBody = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrBody))
	resp.Body.Close()
	if err != nil {
		return err
	}
	// Restore the body so the caller still sees exactly what the engine said.
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Length", strconv.Itoa(len(body)))

	class := Classify(resp.StatusCode, body)
	r.count(class)

	snap := r.sampler.Snapshot()
	promptTokens, _ := resp.Request.Context().Value(ctxPromptTokens).(int)
	retry := ParseRetryAfter(resp.Header.Get("Retry-After"))
	if retry == 0 {
		retry = RetryAfter(class, snap, promptTokens, r.cfg.RetryAfterMax)
	}

	resp.Header.Set(HeaderRefusal, string(class))
	resp.Header.Set(HeaderVersion, Version)
	resp.Header.Set(HeaderOrigin, "engine")
	resp.Header.Set(HeaderRefusalDynamic, strconv.FormatBool(class.Dynamic()))
	if retry > 0 {
		resp.Header.Set("Retry-After", strconv.Itoa(retry))
	}

	// The engine's own status is authoritative for its own body; but if the
	// class we derived has a well-known status there is no reason to disagree
	// with it. Only 429/503 are normalised, where engines commonly drift.
	if resp.StatusCode == http.StatusServiceUnavailable && class == ClassMaxInflight {
		resp.StatusCode = http.StatusTooManyRequests
	}
	if resp.StatusCode == http.StatusTooManyRequests && class.Dynamic() {
		// keep 429
	}

	r.log.Debug("refusal translated",
		"upstream_status", resp.StatusCode,
		"class", class, "retry_after", retry, "path", resp.Request.URL.Path)
	return nil
}

func (r *Relay) errorHandler(w http.ResponseWriter, req *http.Request, err error) {
	r.upstreamFails.Add(1)
	r.count(ClassEngineUnavailable)
	r.log.Warn("upstream unreachable", "err", err, "path", req.URL.Path)

	body := []byte(`{"error":{"code":"engine_unavailable","message":"the inference engine is unreachable"}}`)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderRefusal, string(ClassEngineUnavailable))
	w.Header().Set(HeaderVersion, Version)
	w.Header().Set(HeaderOrigin, "relay")
	w.Header().Set("Retry-After", "5")
	w.WriteHeader(http.StatusBadGateway)
	_, _ = w.Write(body)
}

// refuse writes a refusal the relay itself decided. Only static classes may be
// used here: see preflight.
func (r *Relay) refuse(w http.ResponseWriter, class Class, detail string,
	extra map[string]string) {
	r.count(class)
	r.preflightHits.Add(1)

	payload := map[string]any{
		"error": map[string]any{
			"code":    string(class),
			"type":    "sparkrelay_refusal",
			"message": detail,
		},
	}
	body, _ := json.Marshal(payload)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderRefusal, string(class))
	w.Header().Set(HeaderVersion, Version)
	w.Header().Set(HeaderOrigin, "relay")
	w.Header().Set(HeaderRefusalDynamic, "false")
	for k, v := range extra {
		w.Header().Set(k, v)
	}
	w.WriteHeader(class.Status())
	_, _ = w.Write(body)
	r.log.Debug("preflight refusal", "class", class, "detail", detail)
}

// unauthorized is the one refusal the relay is entitled to make about a
// dynamic state, because nobody else can make it: the engine never sees the
// request, so it can never answer for it.
func (r *Relay) unauthorized(w http.ResponseWriter, req *http.Request) {
	r.authFails.Add(1)
	r.count(ClassUnauthorized)
	r.logAuthFailure(req)

	body := []byte(`{"error":{"code":"unauthorized","type":"sparkrelay_refusal",` +
		`"message":"a valid API key is required; send Authorization: Bearer <key> or x-api-key: <key>"}}`)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set(HeaderRefusal, string(ClassUnauthorized))
	w.Header().Set(HeaderRefusalDynamic, "false")
	w.Header().Set(HeaderOrigin, "relay")
	w.Header().Set(HeaderVersion, Version)
	w.Header().Set("WWW-Authenticate", `Bearer realm="sparkrelay"`)
	w.WriteHeader(ClassUnauthorized.Status())
	_, _ = w.Write(body)
}

// logAuthFailure reports at most one line per window. An unauthenticated
// scanner would otherwise fill the log with its own noise and bury the one line
// that matters; the counter keeps counting regardless.
func (r *Relay) logAuthFailure(req *http.Request) {
	const window = 10 * time.Second
	now := time.Now().UnixNano()
	last := r.lastAuthLog.Load()
	if now-last < int64(window) {
		return
	}
	if !r.lastAuthLog.CompareAndSwap(last, now) {
		return
	}
	// Never the credential, and never a fragment of it: only whether one was
	// presented at all.
	r.log.Warn("rejected request without a valid key",
		"remote", req.RemoteAddr,
		"path", req.URL.Path,
		"credential_present", PresentedToken(req) != "",
		"auth_failures_total", r.authFails.Load())
}

func (r *Relay) count(c Class) {
	v, _ := r.refusals.LoadOrStore(c, new(int64))
	atomic.AddInt64(v.(*int64), 1)
}

// countConsumer records one request against the caller that made it.
func (r *Relay) countConsumer(name string) {
	if name == "" {
		name = "anonymous"
	}
	v, _ := r.consumers.LoadOrStore(name, new(int64))
	atomic.AddInt64(v.(*int64), 1)
}

func (r *Relay) healthz(w http.ResponseWriter) {
	snap := r.sampler.Snapshot()
	stale := time.Since(snap.At) > 4*r.cfg.SampleInterval
	healthy := snap.HasEngine && !stale

	w.Header().Set("Content-Type", "application/json")
	if !healthy {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	auth := "off"
	if r.auth.Enabled() {
		auth = "on"
	}
	read := "public"
	if r.cfg.ProtectRead {
		read = "protected"
	}
	fmt.Fprintf(w, `{"ok":%t,"engine_seen":%t,"snapshot_age_seconds":%.1f,"version":%q,"auth":%q,"read_endpoints":%q}`,
		healthy, snap.HasEngine, time.Since(snap.At).Seconds(), Version, auth, read)
}

func (r *Relay) selfMetrics(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP sparkrelay_refusals_total Refusals published, by class.\n")
	fmt.Fprintf(w, "# TYPE sparkrelay_refusals_total counter\n")
	r.refusals.Range(func(k, v any) bool {
		fmt.Fprintf(w, "sparkrelay_refusals_total{class=%q} %d\n", k.(Class), atomic.LoadInt64(v.(*int64)))
		return true
	})
	snap := r.sampler.Snapshot()
	fmt.Fprintf(w, "# HELP sparkrelay_auth_failures_total Rejected requests.\n# TYPE sparkrelay_auth_failures_total counter\n")
	fmt.Fprintf(w, "sparkrelay_auth_failures_total %d\n", r.authFails.Load())
	fmt.Fprintf(w, "# HELP sparkrelay_auth_keys Configured caller keys; 0 means the gate is open.\n# TYPE sparkrelay_auth_keys gauge\n")
	fmt.Fprintf(w, "sparkrelay_auth_keys %d\n", r.auth.Count())
	fmt.Fprintf(w, "# HELP sparkrelay_requests_total Requests received.\n# TYPE sparkrelay_requests_total counter\n")
	fmt.Fprintf(w, "sparkrelay_requests_total %d\n", r.requests.Load())
	// Per-consumer volume, so one noisy caller is visible as itself rather than
	// as general load. Emitted only for names actually seen — a configured key
	// that has never called is absent, which is the useful signal (it means the
	// credential is unused and can be revoked).
	fmt.Fprintf(w, "# HELP sparkrelay_requests_by_consumer_total Requests received, by authenticated caller.\n# TYPE sparkrelay_requests_by_consumer_total counter\n")
	r.consumers.Range(func(k, v any) bool {
		fmt.Fprintf(w, "sparkrelay_requests_by_consumer_total{consumer=%q} %d\n",
			k.(string), atomic.LoadInt64(v.(*int64)))
		return true
	})
	fmt.Fprintf(w, "# HELP sparkrelay_inflight Requests in flight.\n# TYPE sparkrelay_inflight gauge\n")
	fmt.Fprintf(w, "sparkrelay_inflight %d\n", r.inflight.Load())
	fmt.Fprintf(w, "# HELP sparkrelay_upstream_errors_total Upstream transport failures.\n# TYPE sparkrelay_upstream_errors_total counter\n")
	fmt.Fprintf(w, "sparkrelay_upstream_errors_total %d\n", r.upstreamFails.Load())
	fmt.Fprintf(w, "# HELP sparkrelay_snapshot_age_seconds Age of the current metric snapshot.\n# TYPE sparkrelay_snapshot_age_seconds gauge\n")
	fmt.Fprintf(w, "sparkrelay_snapshot_age_seconds %.3f\n", time.Since(snap.At).Seconds())
	fmt.Fprintf(w, "# HELP sparkrelay_engine_up Whether the engine metrics endpoint answered.\n# TYPE sparkrelay_engine_up gauge\n")
	fmt.Fprintf(w, "sparkrelay_engine_up %s\n", boolFloat(snap.HasEngine))
}

func boolFloat(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// ctxPromptTokens carries this request's estimated prompt size from the
// ingress to modifyResponse, which is the only place that knows a refusal's
// class and therefore whether a prefill-aware wait matters.
type ctxKey string

const ctxPromptTokens ctxKey = "sparkrelay.prompt_tokens"

// ctxConsumer carries the name of the caller that authenticated, for logs and
// metrics. "anonymous" when the gate is open, because a missing name is a fact
// about configuration, not about the caller.
const ctxConsumer ctxKey = "sparkrelay.consumer"

// estimatePromptTokens is a cheap character-based estimate, used only to make
// Retry-After scale with the request. It is never used to refuse anything: an
// estimate must not be able to reject a valid request.
func estimatePromptTokens(bodyBytes int64) int {
	if bodyBytes <= 0 {
		return 0
	}
	// ~4 characters per token is close enough for a wait estimate across
	// English, code and JSON boilerplate.
	return int(bodyBytes / 4)
}

func hasJSONContentType(req *http.Request) bool {
	return strings.Contains(req.Header.Get("Content-Type"), "json")
}
