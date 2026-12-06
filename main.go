// Package main implements sparkRelay: a small, stateless relay that sits in
// front of a local inference endpoint and turns the engine's own refusals into
// one published, versioned vocabulary.
//
// Design rule, enforced throughout this codebase:
//
//	Static facts   -> the relay MAY refuse (model absent, max_tokens over cap).
//	Dynamic states -> the relay MUST NOT invent a refusal. It translates and
//	                  annotates only; the engine is the authority.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Version is overridden at build time with -ldflags "-X main.Version=...".
var Version = "dev"

func main() {
	var cfg Config

	flag.StringVar(&cfg.Listen, "listen", ":18301", "address to listen on")
	flag.StringVar(&cfg.Backend, "backend", "http://127.0.0.1:18300",
		"upstream engine base URL")
	flag.StringVar(&cfg.EngineMetrics, "engine-metrics", "",
		"engine metrics URL (default: <backend>/metrics)")
	flag.StringVar(&cfg.HostMetrics, "host-metrics", "",
		"host exporter metrics URL, optional; enables the host block of /v1/capacity")
	flag.StringVar(&cfg.Adapter, "adapter", "auto",
		"engine adapter: auto|tensorfold|vllm|openai")
	flag.DurationVar(&cfg.SampleInterval, "sample-interval", time.Second,
		"metrics sampling interval")
	flag.DurationVar(&cfg.DiscoveryInterval, "discovery-interval", 60*time.Second,
		"how often to re-read the engine's model list")
	flag.DurationVar(&cfg.ResponseHeaderTimeout, "response-header-timeout", 0,
		"upstream response header timeout; 0 disables (recommended for LLM prefill)")
	flag.StringVar(&cfg.APIKey, "api-key", "",
		"bearer key sent upstream; empty passes the caller's Authorization through")
	flag.Int64Var(&cfg.MaxBodyBytes, "max-body-bytes", 8<<20,
		"maximum request body size in bytes")
	flag.IntVar(&cfg.MaxTokensCap, "max-tokens-cap", 0,
		"refuse requests whose max_tokens exceeds this; 0 disables")
	flag.IntVar(&cfg.RetryAfterMax, "retry-after-max", 120,
		"upper bound, in seconds, for a computed Retry-After")
	flag.StringVar(&cfg.MemoryGuard, "memory-guard", "unknown",
		"engine memory governor state, reported by /v1/capacity: armed|off|unknown")
	flag.BoolVar(&cfg.Trace, "trace", false, "log every refusal at info level")

	flag.Parse()

	level := slog.LevelWarn
	if cfg.Trace {
		level = slog.LevelInfo
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if err := cfg.Validate(); err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}

	sampler := NewSampler(cfg, log)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go sampler.Run(ctx)

	relay, err := NewRelay(cfg, sampler, log)
	if err != nil {
		log.Error("cannot build relay", "err", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           relay,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: a completion may stream for many minutes.
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Warn("shutdown", "err", err)
		}
	}()

	log.Info("sparkRelay listening",
		"addr", cfg.Listen, "backend", cfg.Backend, "adapter", cfg.Adapter, "version", Version)

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}
