package guestd

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestWorkspaceSessionMetadataAndInterruptedPurge(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{InstanceID: "logical", Token: strings.Repeat("p", 40), Workspace: filepath.Join(dir, "work"), StateDir: filepath.Join(dir, "state")}
	s, c, _, _ := rpcGuest(t, cfg)
	for _, id := range []string{"", "..", "A/B", "a\\b", "index.json", "CON", "Lpt3", strings.Repeat("x", 129)} {
		if err := c.EnsureSession(t.Context(), id, "", "", "dot-default", 1); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(id, err)
		}
	}
	if err := c.EnsureSession(t.Context(), "primary", "PRIMARY_DOT", "", "dot-default", 1); err != nil {
		t.Fatal(err)
	}
	if err := c.PurgeSession(t.Context(), "primary"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if err := c.EnsureSession(t.Context(), "gone", "TASK_SUBSESSION", "", "dot-default", 1); err != nil {
		t.Fatal(err)
	}
	// Simulate a stop after the private commit but before publishing either change.
	s.sessions.mu.Lock()
	e := s.sessions.entries["gone"]
	e.Purged = true
	err := s.sessions.save("gone", e)
	s.sessions.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	_, next, _, _ := rpcGuest(t, cfg)
	if _, err = next.Stat(t.Context(), "sessions/gone"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err = next.EnsureSession(t.Context(), "gone", "", "", "dot-default", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if err = next.PurgeSession(t.Context(), "gone"); err != nil {
		t.Fatal(err)
	}
}
