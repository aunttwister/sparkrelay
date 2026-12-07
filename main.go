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
		"credential this relay presents to the engine; prefer -api-key-file in production")
	flag.StringVar(&cfg.APIKeyFile, "api-key-file", "",
		"file holding the engine credential, read once at startup (0600, mounted read-only)")
	flag.Func("client-key", "key a caller may present (repeatable); enables inbound authentication",
		func(v string) error { cfg.ClientKeys = append(cfg.ClientKeys, ClientKey{Key: v}); return nil })
	flag.StringVar(&cfg.ClientKeysFile, "client-keys-file", "",
		"file of caller keys, one per line, # comments; combined with -client-key and SPARKRELAY_CLIENT_KEYS")
	flag.BoolVar(&cfg.ProtectRead, "protect-read", false,
		"require a key for /v1/capacity and /metrics as well; default leaves them public")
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

	upstream, err := ResolveUpstreamKey(cfg.APIKey, cfg.APIKeyFile)
	if err != nil {
		log.Error("cannot load upstream credential", "err", err)
		os.Exit(2)
	}
	cfg.APIKey = upstream

	keys, err := LoadClientKeys(cfg.ClientKeys, cfg.ClientKeysFile)
	if err != nil {
		log.Error("cannot load caller keys", "err", err)
		os.Exit(2)
	}
	cfg.ClientKeys = keys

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

	// Configuration mistakes that would be invisible at runtime.
	if !relay.auth.Enabled() {
		log.Warn("inbound authentication is OFF: any client that can reach this " +
			"port may use the engine; enable it with -client-key or SPARKRELAY_CLIENT_KEYS")
	} else if cfg.APIKey == "" {
		log.Warn("caller keys are configured but no upstream credential is: caller " +
			"credentials are stripped and nothing is forwarded to the engine")
	}
	for _, n := range relay.auth.ShortKeys() {
		log.Warn("accepted key is short enough to guess", "length", n, "minimum_advised", MinKeyLength)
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
		"addr", cfg.Listen, "backend", cfg.Backend, "adapter", cfg.Adapter,
		"version", Version, "caller_keys", relay.auth.Count(),
		"consumers", relay.auth.Labels(),
		"read_endpoints_protected", cfg.ProtectRead)

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}
