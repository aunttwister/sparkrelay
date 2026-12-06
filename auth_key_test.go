package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveUpstreamKeyPrecedence(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "key")
	if err := os.WriteFile(f, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("SPARKRELAY_API_KEY", "from-env")

	if got, _ := ResolveUpstreamKey("explicit", f); got != "explicit" {
		t.Errorf("explicit should win, got %q", got)
	}
	// The trailing newline must not become part of the credential.
	if got, _ := ResolveUpstreamKey("", f); got != "from-file" {
		t.Errorf("file should win over env, got %q", got)
	}
	if got, _ := ResolveUpstreamKey("", ""); got != "from-env" {
		t.Errorf("env is the fallback, got %q", got)
	}
}

func TestResolveUpstreamKeyErrors(t *testing.T) {
	dir := t.TempDir()
	if _, err := ResolveUpstreamKey("", filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing file must be an error, not a silent empty credential")
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte("\n  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveUpstreamKey("", empty); err == nil {
		t.Error("an empty file must be an error")
	}
}
