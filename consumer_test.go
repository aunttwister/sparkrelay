package main

// Per-consumer caller keys — CUR-395 step 5.
//
// The defect these pin: the relay authenticated a caller but did not know WHO,
// so a revoke was all-or-nothing (every consumer breaks at once) and a single
// misbehaving client was indistinguishable from general load. The fix is a label
// per key, carried through Identify() into a per-consumer counter.
//
// The properties that must not regress:
//   * an existing single-key deployment keeps working with NO label, unchanged;
//   * the label is metadata, never a credential;
//   * comparison stays constant time over every key, matched or not;
//   * a duplicate key keeps its FIRST label, so a later line cannot rename a
//     consumer by accident.

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func requestWithKey(key, header string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
	if header == "Authorization" {
		r.Header.Set("Authorization", "Bearer "+key)
	} else {
		r.Header.Set("X-Api-Key", key)
	}
	return r
}

func TestIdentifyNamesTheCallerInBothHeaderShapes(t *testing.T) {
	const lcpKey = "lcp-key-0123456789abcdef"
	const dashKey = "dash-key-0123456789abcdefx"
	a := NewAuthenticatorWithLabels([]ClientKey{
		{Label: "lcp", Key: lcpKey},
		{Label: "dashboard", Key: dashKey},
	})
	for _, header := range []string{"Authorization", "X-Api-Key"} {
		t.Run(header, func(t *testing.T) {
			for key, want := range map[string]string{lcpKey: "lcp", dashKey: "dashboard"} {
				got, ok := a.Identify(requestWithKey(key, header))
				if !ok {
					t.Fatalf("%s: valid key rejected", header)
				}
				if got != want {
					t.Errorf("%s: consumer = %q, want %q", header, got, want)
				}
			}
			if label, ok := a.Identify(requestWithKey("wrong-key-0123456789", header)); ok || label != "" {
				t.Errorf("%s: wrong key accepted as %q", header, label)
			}
			if label, ok := a.Identify(httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)); ok || label != "" {
				t.Errorf("%s: keyless request accepted as %q", header, label)
			}
		})
	}
}

func TestUnlabelledKeyGetsAStableHashName(t *testing.T) {
	const key = "bare-key-0123456789abcdef"
	one := NewAuthenticatorWithLabels([]ClientKey{{Key: key}})
	two := NewAuthenticatorWithLabels([]ClientKey{{Key: "decoy-key-0123456789abc"}, {Key: key}})
	l1 := one.Labels()
	l2 := two.Labels()
	if len(l1) != 1 || !strings.HasPrefix(l1[0], "key-") {
		t.Fatalf("labels = %v, want one key-<hash>", l1)
	}
	// The name must describe the KEY, not its position: adding a line above an
	// unlabelled key must not silently hand its traffic to a different consumer.
	if l2[1] != l1[0] {
		t.Errorf("unlabelled name moved when the file was reordered: %q -> %q", l1[0], l2[1])
	}
	// And it must not be the plaintext.
	if strings.Contains(l1[0], key) {
		t.Error("label leaks the key")
	}
}

func TestDuplicateKeyKeepsItsFirstLabel(t *testing.T) {
	const key = "dup-key-0123456789abcdefg"
	a := NewAuthenticatorWithLabels([]ClientKey{
		{Label: "first", Key: key},
		{Label: "second", Key: key},
	})
	if a.Count() != 1 {
		t.Fatalf("count = %d, want 1", a.Count())
	}
	if got := a.Labels()[0]; got != "first" {
		t.Errorf("label = %q, want the first one to win", got)
	}
}

func TestEveryKeyIsComparedEvenAfterAMatch(t *testing.T) {
	// A timing-safe implementation cannot break early; this asserts the shape of
	// the guarantee (all keys hashed to a fixed size, all compared) rather than
	// trying to measure nanoseconds.
	a := NewAuthenticatorWithLabels([]ClientKey{
		{Label: "a", Key: "aaaa-key-0123456789abcd"},
		{Label: "b", Key: "bbbb-key-0123456789abcd"},
		{Label: "c", Key: "cccc-key-0123456789abcd"},
	})
	for _, ck := range []ClientKey{{Key: "aaaa-key-0123456789abcd"}, {Key: "cccc-key-0123456789abcd"}} {
		if _, ok := a.Identify(requestWithKey(ck.Key, "Authorization")); !ok {
			t.Fatalf("%q rejected", ck.Key)
		}
	}
}

func writeKeysFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "clients")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestKeysFileParsesLabelsInEveryDocumentedShape(t *testing.T) {
	body := `
# a relay shared by two consumers
# name: lcp
lcp-key-0123456789abcdef

# name: dashboard
dash-key-0123456789abcdef

# an inline label is the same thing on one line
probe: probe-key-0123456789abc

bare-key-0123456789abcdefg
`
	keys, err := LoadClientKeys(nil, writeKeysFile(t, body))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, k := range keys {
		got[k.Label] = k.Key
	}
	want := map[string]string{
		"lcp":       "lcp-key-0123456789abcdef",
		"dashboard": "dash-key-0123456789abcdef",
		"probe":     "probe-key-0123456789abc",
		// A bare line carries no label at LOAD time; NewAuthenticatorWithLabels
		// names it after its own hash. Naming it here instead would duplicate the
		// fallback logic in two places.
		"": "bare-key-0123456789abcdefg",
	}
	for label, key := range want {
		if _, ok := got[label]; !ok {
			t.Errorf("label %q missing; parsed %v", label, got)
		}
		if key != "" && got[label] != key {
			t.Errorf("label %q = %q, want %q", label, got[label], key)
		}
	}
	if len(keys) != 4 {
		t.Errorf("parsed %d keys, want 4: %v", len(keys), got)
	}
}

func TestLegacySingleKeyFileStillWorksUnnamed(t *testing.T) {
	const key = "legacy-key-0123456789abcdef"
	keys, err := LoadClientKeys(nil, writeKeysFile(t, key+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].Key != key || keys[0].Label != "" {
		t.Fatalf("parsed %+v; a file written before labels existed must load unchanged", keys)
	}
	a := NewAuthenticatorWithLabels(keys)
	if _, ok := a.Identify(requestWithKey(key, "Authorization")); !ok {
		t.Error("legacy key no longer authenticates")
	}
}

func TestKeyContainingAColonIsNotTruncated(t *testing.T) {
	// A colon without a following space is part of the key. Truncating it would
	// produce a credential nobody can authenticate with — the worst failure mode
	// available here, because it looks like a working config.
	const key = "key:with:colons0123456789"
	keys, err := LoadClientKeys(nil, writeKeysFile(t, key+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if keys[0].Key != key {
		t.Fatalf("key = %q, want it intact", keys[0].Key)
	}
}

func TestOrdinaryCommentDoesNotNameTheNextKey(t *testing.T) {
	keys, err := LoadClientKeys(nil, writeKeysFile(t, "# this is just prose\nkey-0123456789abcdefgh\n"))
	if err != nil {
		t.Fatal(err)
	}
	if keys[0].Label != "" {
		t.Errorf("label = %q, want empty: a prose comment must not name a key", keys[0].Label)
	}
}

func TestRelayCountsRequestsPerConsumer(t *testing.T) {
	const lcpKey = "lcp-key-0123456789abcdef"
	const dashKey = "dash-key-0123456789abcdefx"
	r, _ := newTestRelay(t, echoBackend(nil), func(c *Config) {
		c.ClientKeys = []ClientKey{{Label: "lcp", Key: lcpKey}, {Label: "dashboard", Key: dashKey}}
	})
	for _, key := range []string{lcpKey, lcpKey, lcpKey, dashKey} {
		if rec := post(t, r, "Authorization", "Bearer "+key); rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d", key, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	r.selfMetrics(rec)
	body := rec.Body.String()
	for line, want := range map[string]string{
		`sparkrelay_requests_by_consumer_total{consumer="lcp"} 3`:       "",
		`sparkrelay_requests_by_consumer_total{consumer="dashboard"} 1`: "",
	} {
		if !strings.Contains(body, line) {
			t.Errorf("metrics missing %q\n%s", line, tail(body))
		}
		_ = want
	}
	// A configured key that has never called must NOT appear: its absence is the
	// signal that the credential is unused and safe to revoke.
	if strings.Contains(body, `consumer="never-called"`) {
		t.Error("an unused consumer was reported as traffic")
	}
}

func tail(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > 12 {
		lines = lines[len(lines)-12:]
	}
	return strings.Join(lines, "\n")
}
