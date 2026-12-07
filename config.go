package main

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Config is the whole configuration surface. Every endpoint is a flag, so the
// binary makes no assumption about where it runs, what it fronts, or what that
// engine calls its metrics.
type Config struct {
	Listen                string
	Backend               string
	EngineMetrics         string
	HostMetrics           string
	Adapter               string
	SampleInterval        time.Duration
	DiscoveryInterval     time.Duration
	ResponseHeaderTimeout time.Duration
	APIKey                string
	APIKeyFile            string
	ClientKeys            []ClientKey
	ClientKeysFile        string
	ProtectRead           bool
	MaxBodyBytes          int64
	MaxTokensCap          int
	RetryAfterMax         int
	MemoryGuard           string
	Trace                 bool
}

// EngineMetricsURL resolves the engine metrics endpoint, defaulting to the
// conventional <backend>/metrics.
func (c Config) EngineMetricsURL() string {
	if c.EngineMetrics != "" {
		return c.EngineMetrics
	}
	return strings.TrimRight(c.Backend, "/") + "/metrics"
}

// Validate rejects configurations that would silently misbehave at runtime.
func (c Config) Validate() error {
	if !strings.HasPrefix(c.Backend, "http://") && !strings.HasPrefix(c.Backend, "https://") {
		return fmt.Errorf("backend must be an absolute http(s) URL, got %q", c.Backend)
	}
	switch c.Adapter {
	case "auto", "tensorfold", "vllm", "openai":
	default:
		return fmt.Errorf("adapter must be auto|tensorfold|vllm|openai, got %q", c.Adapter)
	}
	switch c.MemoryGuard {
	case "armed", "off", "unknown":
	default:
		return fmt.Errorf("memory-guard must be armed|off|unknown, got %q", c.MemoryGuard)
	}
	if c.SampleInterval <= 0 {
		return errors.New("sample-interval must be positive")
	}
	if c.MaxBodyBytes <= 0 {
		return errors.New("max-body-bytes must be positive")
	}
	if c.RetryAfterMax <= 0 {
		return errors.New("retry-after-max must be positive")
	}
	return nil
}
