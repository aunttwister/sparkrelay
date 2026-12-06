package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// preflight performs the ONLY refusals the relay is entitled to make on its own:
// static facts about the request or the deployment.
//
// It deliberately does not check prompt length. Computing that honestly needs the
// model's tokenizer, which is the engine's job and would put a tokenizer copy on
// the hot path. The engine emits prompt_too_large; the relay translates it.
//
// Returns ok=false with a class when the request must be refused.
func (r *Relay) preflight(req *http.Request) (class Class, detail string, ok bool) {
	if req.Method != http.MethodPost || !hasJSONContentType(req) {
		return "", "", true
	}
	if !strings.HasPrefix(req.URL.Path, "/v1/") {
		return "", "", true
	}

	// Inspect a bounded prefix and put it back, so nothing is consumed from the
	// stream the proxy will forward. 1 MiB is far more than the metadata fields
	// need and bounds the relay's per-request memory.
	const inspectLimit = 1 << 20
	prefix, err := io.ReadAll(io.LimitReader(req.Body, inspectLimit))
	if err != nil {
		return "", "", true // cannot prove anything: let the engine decide
	}
	req.Body = struct {
		io.Reader
		io.Closer
	}{
		Reader: io.MultiReader(bytes.NewReader(prefix), req.Body),
		Closer: req.Body,
	}

	var payload struct {
		Model               string `json:"model"`
		MaxTokens           *int   `json:"max_tokens"`
		MaxCompletionTokens *int   `json:"max_completion_tokens"`
	}
	if err := json.Unmarshal(prefix, &payload); err != nil {
		// Truncated prefix or not the shape we expect: fail open. The relay must
		// never reject a request it could not read.
		return "", "", true
	}

	if payload.Model != "" {
		if served, known := r.sampler.ModelServed(payload.Model); known && !served {
			return ClassModelAbsent, "model is not served by this endpoint: " + payload.Model, false
		}
	}

	if r.cfg.MaxTokensCap > 0 {
		want := 0
		if payload.MaxTokens != nil {
			want = *payload.MaxTokens
		}
		if payload.MaxCompletionTokens != nil && *payload.MaxCompletionTokens > want {
			want = *payload.MaxCompletionTokens
		}
		if want > r.cfg.MaxTokensCap {
			return ClassInvalidRequest,
				"max_tokens exceeds the cap published by this endpoint", false
		}
	}

	return "", "", true
}
