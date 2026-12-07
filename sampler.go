package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Snapshot is the relay's entire view of the world. It is rebuilt on a timer and
// read by request handlers. The hot path never parses metrics: it reads this
// struct. That is what keeps the relay's cost independent of traffic, and what
// stops a slow scrape from ever slowing a completion.
type Snapshot struct {
	At     time.Time
	Engine string // profile name in use

	HasEngine bool
	Running   float64
	Waiting   float64

	HasLanes   bool
	LanesTotal float64
	LanesFree  float64

	HasKV       bool
	KVAvailable float64
	KVCapacity  float64

	PrefillTokensPerSecond float64
	AvgRequestSeconds      float64

	// ServiceSecondsP90 is the 90th percentile of finished-request latency,
	// read from the engine's own histogram. The mean is the wrong instrument
	// for a caller deciding how long to wait for a slot: measured on the Spark
	// 2026-12-07, mean 2.3 s while 25 of 26 requests took up to 5 s, and a
	// budget built on the mean produced five failovers that one second of
	// patience would have avoided. Zero means "not measured".
	ServiceSecondsP90 float64

	Refusals        map[string]float64
	Failures        map[string]float64
	WaitingByReason map[string]float64

	// AdmissionRefusalAt is when the engine last REFUSED a request at its
	// admission gate (max_inflight, admission capacity, or engine_busy).
	//
	// This is the only evidence a relay can have that "lanes are free" is not
	// the same fact as "this request will be served". Measured on the Spark
	// 2026-12-07: six concurrent streams against --max-inflight 4, two were
	// refused 429 while the engine reported 8 of 8 lanes free — the lane gauge
	// described a limit that was not the binding one. A caller deciding whether
	// to wait must be told about the gate that actually refused, so the relay
	// remembers the moment it happened rather than inferring one from lanes.
	AdmissionRefusalAt time.Time

	HasHost       bool
	HostMemAvail  float64
	HostMemTotal  float64
	HostSwapFree  float64
	HostMemRatio  float64
	HostMemSource string
}

// Sampler folds the engine's and the exporter's metric endpoints into Snapshots.
type Sampler struct {
	cfg    Config
	log    *slog.Logger
	client *http.Client

	mu   sync.RWMutex
	snap Snapshot

	// previous counter values, for rate conversion
	prevTokens float64
	prevSecs   float64
	prevAt     time.Time

	// previous refusal counts, so a rise can be timestamped
	prevRefusals map[string]float64

	modelsMu   sync.RWMutex
	models     map[string]bool
	modelsSeen time.Time
}

// NewSampler builds a sampler.
func NewSampler(cfg Config, log *slog.Logger) *Sampler {
	return &Sampler{
		cfg: cfg,
		log: log,
		client: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				Proxy:               nil, // a scrape must not inherit caller proxy settings
				MaxIdleConnsPerHost: 2,
			},
		},
		models:       map[string]bool{},
		prevRefusals: map[string]float64{},
		snap: Snapshot{
			Refusals:        map[string]float64{},
			Failures:        map[string]float64{},
			WaitingByReason: map[string]float64{},
			Engine:          cfg.Adapter,
		},
	}
}

// Run samples until the context is cancelled.
func (s *Sampler) Run(ctx context.Context) {
	s.refresh(ctx)

	sample := time.NewTicker(s.cfg.SampleInterval)
	defer sample.Stop()
	discovery := time.NewTicker(s.cfg.DiscoveryInterval)
	defer discovery.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sample.C:
			s.sampleEngine(ctx)
			s.sampleHost(ctx)
		case <-discovery.C:
			s.discoverModels(ctx)
		}
	}
}

func (s *Sampler) refresh(ctx context.Context) {
	s.sampleEngine(ctx)
	s.sampleHost(ctx)
	s.discoverModels(ctx)
}

// Snapshot returns a copy of the current view.
func (s *Sampler) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.snap
	out.Refusals = copyMap(s.snap.Refusals)
	out.Failures = copyMap(s.snap.Failures)
	out.WaitingByReason = copyMap(s.snap.WaitingByReason)
	return out
}

// ModelServed reports whether the engine's model list contains name.
//
// When the engine publishes no list, every model is treated as served: the relay
// must never invent a refusal it cannot prove.
func (s *Sampler) ModelServed(name string) (served, known bool) {
	s.modelsMu.RLock()
	defer s.modelsMu.RUnlock()
	if len(s.models) == 0 {
		return true, false
	}
	if s.models[name] {
		return true, true
	}
	// A served alias may be namespaced, e.g. "org/name".
	for m := range s.models {
		if strings.HasSuffix(m, "/"+name) || strings.HasSuffix(name, "/"+m) {
			return true, true
		}
	}
	return false, true
}

func (s *Sampler) sampleEngine(ctx context.Context) {
	samples, err := s.scrape(ctx, s.cfg.EngineMetricsURL())
	if err != nil {
		s.log.Debug("engine scrape failed", "err", err)
		s.markEngineDown()
		return
	}
	s.applyEngine(samples, s.profile(samples))
}

func (s *Sampler) profile(samples []Sample) Profile {
	if s.cfg.Adapter != "auto" {
		if p, ok := ProfileByName(s.cfg.Adapter); ok {
			return p
		}
	}
	return DetectProfile(samples)
}

func (s *Sampler) markEngineDown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.HasEngine = false
	s.snap.At = time.Now()
}

func (s *Sampler) applyEngine(samples []Sample, p Profile) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	s.snap.At = now
	s.snap.Engine = p.Name
	s.snap.HasEngine = len(samples) > 0
	if len(samples) == 0 {
		return
	}

	if v, ok := firstValue(samples, p.Running...); ok {
		s.snap.Running = v
	}
	if v, ok := firstValue(samples, p.Waiting...); ok {
		s.snap.Waiting = v
	}
	if v, ok := firstValue(samples, p.LanesTotal...); ok {
		s.snap.LanesTotal = v
		s.snap.HasLanes = true
	}
	if v, ok := firstValue(samples, p.LanesFree...); ok {
		s.snap.LanesFree = v
		s.snap.HasLanes = true
	}
	if v, ok := firstValue(samples, p.KVAvail...); ok {
		s.snap.KVAvailable = v
		s.snap.HasKV = true
	}
	if v, ok := firstValue(samples, p.KVCapacity...); ok {
		s.snap.KVCapacity = v
		s.snap.HasKV = true
	}

	prevRefusals := s.prevRefusals
	s.snap.Refusals = refusalCounts(samples, p.Refusals)
	// Which admission refusals are new since the previous scrape? The engine's
	// counters are monotonic, so a rise between two samples happened inside the
	// last sample interval — that timestamp is what makes "admission was closed
	// a moment ago" a measurement instead of a guess.
	for class, value := range s.snap.Refusals {
		if !isAdmissionClass(class) {
			continue
		}
		if was, ok := prevRefusals[class]; ok && value > was {
			s.snap.AdmissionRefusalAt = now
		}
	}
	s.prevRefusals = s.snap.Refusals
	s.snap.Failures = refusalCounts(samples, p.Failures)
	if p.WaitingByReason != "" {
		s.snap.WaitingByReason = refusalCounts(samples, p.WaitingByReason)
	}

	// Prefill throughput = tokens processed per second actually spent
	// prefilling. Idle time between requests must not dilute it, which is why
	// this divides by the prefill-seconds counter and not by wall clock.
	//
	// Between requests the counters do not move, so the instantaneous rate is
	// undefined; fall back to the lifetime ratio rather than reporting null.
	// A caller sizing a wait from a stale-but-real average is better served
	// than one told "unknown" because nothing happened in the last second.
	if len(p.PrefillTokens) > 0 && len(p.PrefillSecs) > 0 {
		tok, okTok := firstValue(samples, p.PrefillTokens...)
		secs, okSecs := firstValue(samples, p.PrefillSecs...)
		if okTok && okSecs {
			updated := false
			reset := false
			if !s.prevAt.IsZero() {
				dTok := tok - s.prevTokens
				dSecs := secs - s.prevSecs
				// A decrease means the engine restarted and the counters
				// restarted with it. Keep the last good rate rather than
				// deriving a nonsense one from a fresh counter.
				if dTok < 0 || dSecs < 0 {
					reset = true
				}
				if dTok > 0 && dSecs > 0.05 {
					s.snap.PrefillTokensPerSecond = dTok / dSecs
					updated = true
				}
			}
			if !updated && !reset && secs > 1 && tok > 0 {
				s.snap.PrefillTokensPerSecond = tok / secs
			}
			s.prevTokens, s.prevSecs, s.prevAt = tok, secs, now
		}
	}

	if len(p.LatencyBuckets) > 0 {
		// Prefer the tail of the real distribution. Each name is tried in
		// order, so an engine that publishes only one of the two histogram
		// spellings still answers.
		for _, name := range p.LatencyBuckets {
			if v, ok := histogramQuantile(samples, []string{name}, serviceQuantile); ok && v > 0 {
				s.snap.ServiceSecondsP90 = v
				break
			}
		}
	}
	if sum, ok := firstValue(samples, p.LatencySum...); ok {
		if cnt, ok2 := firstValue(samples, p.LatencyCount...); ok2 && cnt > 0 {
			s.snap.AvgRequestSeconds = sum / cnt
		}
	}
}

func refusalCounts(samples []Sample, name string) map[string]float64 {
	if name == "" {
		return map[string]float64{}
	}
	return SumByLabel(samples, name, "reason")
}

func (s *Sampler) sampleHost(ctx context.Context) {
	if s.cfg.HostMetrics == "" {
		return
	}
	samples, err := s.scrape(ctx, s.cfg.HostMetrics)
	if err != nil {
		s.log.Debug("host scrape failed", "err", err)
		return
	}

	avail, ok := firstValue(samples,
		"zgx_unified_memory_available_bytes",
		"node_memory_MemAvailable_bytes",
		"host_memory_available_bytes",
	)
	if !ok {
		return
	}
	total, _ := firstValue(samples,
		"zgx_unified_memory_total_bytes",
		"zgx_unified_memory_bytes",
		"node_memory_MemTotal_bytes",
		"host_memory_total_bytes",
	)
	swap, _ := firstValue(samples,
		"zgx_swap_free_bytes",
		"node_memory_SwapFree_bytes",
		"host_swap_free_bytes",
	)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.HasHost = true
	s.snap.HostMemAvail = avail
	s.snap.HostMemTotal = total
	s.snap.HostSwapFree = swap
	s.snap.HostMemSource = s.cfg.HostMetrics
	if total > 0 {
		s.snap.HostMemRatio = avail / total
	}
}

// discoverModels reads the engine's model list once per discovery interval. It
// feeds the static refusals the relay is allowed to make.
func (s *Sampler) discoverModels(ctx context.Context) {
	url := strings.TrimRight(s.cfg.Backend, "/") + "/v1/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	if s.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		s.log.Debug("model discovery failed", "err", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}

	var payload struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
		Models []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return
	}

	next := map[string]bool{}
	for _, m := range payload.Data {
		if m.ID != "" {
			next[m.ID] = true
		}
	}
	for _, m := range payload.Models {
		if m.ID != "" {
			next[m.ID] = true
		}
	}
	if len(next) == 0 {
		return
	}

	s.modelsMu.Lock()
	s.models = next
	s.modelsSeen = time.Now()
	s.modelsMu.Unlock()
	s.log.Debug("model list refreshed", "count", len(next))
}

func (s *Sampler) scrape(ctx context.Context, url string) ([]Sample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &httpError{status: resp.StatusCode, url: url}
	}
	return ParseMetrics(resp.Body, 16<<20)
}

type httpError struct {
	status int
	url    string
}

func (e *httpError) Error() string {
	return "unexpected status from " + e.url + ": " + http.StatusText(e.status)
}

func copyMap(in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// isAdmissionClass names the refusals that mean "the engine would not take this
// request yet", as opposed to "the engine cannot ever serve this request". Only
// the former makes waiting worthwhile.
func isAdmissionClass(class string) bool {
	switch class {
	case "max_inflight_exceeded", "max_inflight_per_key_exceeded",
		"admission_capacity_exceeded", "engine_busy", "requests_per_second_exceeded":
		return true
	}
	return false
}
