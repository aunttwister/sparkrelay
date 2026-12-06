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

// Authenticator answers one question: may this request proceed? It holds
// hashes, never plaintext, so a heap dump or a /debug surface cannot yield a
// usable key.
type Authenticator struct {
	hashes [][sha256.Size]byte
	short  []int // lengths of keys below MinKeyLength, for the startup warning
}

// NewAuthenticator builds the gate from plaintext keys supplied by the
// operator. The plaintext is not retained.
func NewAuthenticator(keys []string) *Authenticator {
	a := &Authenticator{}
	for _, k := range keys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		sum := sha256.Sum256([]byte(k))
		// De-duplicate: the same key given twice is still one key.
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
		a.hashes = append(a.hashes, sum)
	}
	return a
}

// Enabled reports whether a gate exists at all.
func (a *Authenticator) Enabled() bool { return len(a.hashes) > 0 }

// Count is the number of distinct accepted keys.
func (a *Authenticator) Count() int { return len(a.hashes) }

// ShortKeys returns the lengths of accepted keys that are below MinKeyLength.
func (a *Authenticator) ShortKeys() []int { return a.short }

// Check is constant time with respect to the presented credential: the token is
// hashed to a fixed 32 bytes before comparison, so response timing cannot
// distinguish a wrong key of the right length from a wrong key of any other
// length, and every configured key is compared even after a match.
func (a *Authenticator) Check(r *http.Request) bool {
	tok := PresentedToken(r)
	if tok == "" {
		return false
	}
	sum := sha256.Sum256([]byte(tok))
	var match int
	for i := range a.hashes {
		match |= subtle.ConstantTimeCompare(sum[:], a.hashes[i][:])
	}
	return match == 1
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
func LoadClientKeys(explicit []string, file string) ([]string, error) {
	keys := make([]string, 0, len(explicit)+2)
	keys = append(keys, explicit...)

	// An environment variable keeps the key out of the process table and out of
	// `docker inspect`, which a flag list does not. A file keeps it out of both,
	// plus out of the unit file. All three are supported; the caller chooses.
	if env := os.Getenv("SPARKRELAY_CLIENT_KEYS"); env != "" {
		keys = append(keys, strings.Split(env, ",")...)
	}
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("read client keys file: %w", err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			keys = append(keys, line)
		}
	}
	return keys, nil
}
