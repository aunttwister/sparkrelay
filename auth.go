package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// MinKeyLength is the shortest credential this relay will accept without a
// warning. Anything shorter is a typo or a placeholder, and the warning is the
// only thing standing between a placeholder and an open door.
const MinKeyLength = 16

// ClientKey is one accepted caller credential and the NAME of whoever holds it.
//
// The name is the point. A relay that knows only "this key is valid" cannot
// answer the two questions an operator asks during an incident: which consumer
// is hammering me, and can I revoke just that one? With no label a revoke is
// all-or-nothing — every consumer breaks at once — and per-consumer traffic is
// invisible, so a single bad client looks like general load.
type ClientKey struct {
	Label string
	Key   string
}

// Authenticator answers one question: may this request proceed, and as whom? It
// holds hashes, never plaintext, so a heap dump or a /debug surface cannot yield
// a usable key.
type Authenticator struct {
	hashes [][sha256.Size]byte
	labels []string // parallel to hashes
	short  []int    // lengths of keys below MinKeyLength, for the startup warning
}

// NewAuthenticator builds the gate from unlabelled plaintext keys. Kept because
// most callers configure one key; it names each one after its own hash so the
// label is still stable enough to revoke by.
func NewAuthenticator(keys []string) *Authenticator {
	labelled := make([]ClientKey, 0, len(keys))
	for _, k := range keys {
		labelled = append(labelled, ClientKey{Key: k})
	}
	return NewAuthenticatorWithLabels(labelled)
}

// NewAuthenticatorWithLabels builds the gate from named keys. The plaintext is
// not retained.
func NewAuthenticatorWithLabels(keys []ClientKey) *Authenticator {
	a := &Authenticator{}
	for _, ck := range keys {
		k := strings.TrimSpace(ck.Key)
		if k == "" {
			continue
		}
		sum := sha256.Sum256([]byte(k))
		// De-duplicate: the same key given twice is still one key. The FIRST
		// label wins, so a duplicate cannot silently rename a consumer.
		dup := false
		for i := range a.hashes {
			if subtle.ConstantTimeCompare(sum[:], a.hashes[i][:]) == 1 {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if len(k) < MinKeyLength {
			a.short = append(a.short, len(k))
		}
		label := strings.TrimSpace(ck.Label)
		if label == "" {
			// Stable identity for an unlabelled key: the first 8 hex of its own
			// hash. It survives a reordering of the file and — unlike an index —
			// it cannot silently point at a different consumer after an edit.
			label = fmt.Sprintf("key-%x", sum[:4])
		}
		a.hashes = append(a.hashes, sum)
		a.labels = append(a.labels, label)
	}
	return a
}

// Enabled reports whether a gate exists at all.
func (a *Authenticator) Enabled() bool { return len(a.hashes) > 0 }

// Count is the number of distinct accepted keys.
func (a *Authenticator) Count() int { return len(a.hashes) }

// Labels returns the consumer names in configuration order.
func (a *Authenticator) Labels() []string {
	out := make([]string, len(a.labels))
	copy(out, a.labels)
	return out
}

// ShortKeys returns the lengths of accepted keys that are below MinKeyLength.
func (a *Authenticator) ShortKeys() []int { return a.short }

// Identify is Check plus WHICH consumer presented the credential.
//
// Constant time with respect to the presented credential: the token is hashed to
// a fixed 32 bytes before comparison, so response timing cannot distinguish a
// wrong key of the right length from a wrong key of any other length, and every
// configured key is compared even after a match — the loop never breaks early,
// so the number of comparisons does not reveal the winning position.
func (a *Authenticator) Identify(r *http.Request) (label string, ok bool) {
	tok := PresentedToken(r)
	if tok == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(tok))
	var match int
	idx := -1
	for i := range a.hashes {
		eq := subtle.ConstantTimeCompare(sum[:], a.hashes[i][:])
		// Record the position only when this comparison matched, but keep
		// scanning: assigning here cannot change the loop's trip count.
		if eq == 1 && idx < 0 {
			idx = i
		}
		match |= eq
	}
	if match != 1 || idx < 0 {
		return "", false
	}
	if idx < len(a.labels) {
		return a.labels[idx], true
	}
	return "", true
}

// Check answers only yes or no; kept for callers that do not need identity.
func (a *Authenticator) Check(r *http.Request) bool {
	_, ok := a.Identify(r)
	return ok
}

// PresentedToken extracts a credential from either header shape. Both are
// accepted because the ecosystems in front of this relay disagree: OpenAI-style
// clients send `Authorization: Bearer`, while the LCP pipeline sends
// `x-api-key`. A relay that understood only one of them would be unusable with
// half its callers.
func PresentedToken(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); auth != "" {
		const prefix = "bearer "
		if len(auth) > len(prefix) && strings.EqualFold(auth[:len(prefix)], prefix) {
			return strings.TrimSpace(auth[len(prefix):])
		}
		// Basic/Digest/Negotiate are not credentials this relay speaks. Falling
		// through to x-api-key is deliberate; treating an unknown scheme as
		// valid would be authentication by header presence.
	}
	if v := r.Header.Get("X-Api-Key"); v != "" {
		return strings.TrimSpace(v)
	}
	return ""
}

// ResolveUpstreamKey resolves the credential the relay presents to the engine,
// in order: explicit flag, then a file, then the environment. A file is the
// preferred shape in production: a flag lands in the compose file and in `ps`,
// and an environment variable still shows in `docker inspect`, while a file
// mounted read-only is visible only to the process.
func ResolveUpstreamKey(explicit, file string) (string, error) {
	if v := strings.TrimSpace(explicit); v != "" {
		return v, nil
	}
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("read api key file: %w", err)
		}
		// A trailing newline is normal in a file and must not become part of
		// the key, or every request fails with a credential that looks right.
		if v := strings.TrimSpace(string(b)); v != "" {
			return v, nil
		}
		return "", fmt.Errorf("api key file %s is empty", file)
	}
	return strings.TrimSpace(os.Getenv("SPARKRELAY_API_KEY")), nil
}

// LoadClientKeys resolves the accepted keys from all sources, in order:
// explicit flags, then the environment, then a file. Duplicates collapse.
//
// The file is the only source that can carry LABELS, because it is the only one
// an operator edits by hand:
//
//	# name: lcp
//	<key>
//	# name: sparksquad
//	<key>
//
//	# any other comment is free text
//	dashboard: <key>          <- equivalently, `label: key` on one line
//
// A bare key is still accepted and is named after its own hash, so an existing
// single-key deployment keeps working unchanged and gains a stable identity.
// The label is metadata, never a credential: it is not hashed and cannot admit
// anything on its own.
func LoadClientKeys(explicit []ClientKey, file string) ([]ClientKey, error) {
	keys := make([]ClientKey, 0, len(explicit)+2)
	keys = append(keys, explicit...)

	// An environment variable keeps the key out of the process table and out of
	// `docker inspect`, which a flag list does not. A file keeps it out of both,
	// plus out of the unit file. All three are supported; the caller chooses.
	if env := os.Getenv("SPARKRELAY_CLIENT_KEYS"); env != "" {
		for _, k := range strings.Split(env, ",") {
			keys = append(keys, ClientKey{Key: k})
		}
	}
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("read client keys file: %w", err)
		}
		pending := ""
		for _, raw := range strings.Split(string(b), "\n") {
			line := strings.TrimSpace(raw)
			if line == "" {
				continue
			}
			if strings.HasPrefix(line, "#") {
				// `# name: <label>` names the NEXT key. Anything else is prose.
				if label, ok := parseNameComment(line); ok {
					pending = label
				}
				continue
			}
			label, key := splitLabelled(line)
			if label == "" {
				label = pending
			}
			pending = ""
			keys = append(keys, ClientKey{Label: label, Key: key})
		}
	}
	return keys, nil
}

// parseNameComment reads `# name: lcp` (any spacing, case-insensitive on the
// word "name"). Returns false for ordinary comments.
func parseNameComment(line string) (string, bool) {
	body := strings.TrimSpace(strings.TrimPrefix(line, "#"))
	const word = "name:"
	if len(body) < len(word) || !strings.EqualFold(body[:len(word)], word) {
		return "", false
	}
	label := strings.TrimSpace(body[len(word):])
	if label == "" {
		return "", false
	}
	return label, true
}

// splitLabelled reads `label: key`. A line with no `": "` separator is a bare
// key. The separator requires a colon FOLLOWED BY SPACE so a key that happens to
// contain a colon is never truncated into a label — a truncated key is a key
// nobody can authenticate with, which is the worst possible failure mode here.
func splitLabelled(line string) (label, key string) {
	idx := strings.Index(line, ": ")
	if idx <= 0 {
		return "", line
	}
	return strings.TrimSpace(line[:idx]), strings.TrimSpace(line[idx+2:])
}
