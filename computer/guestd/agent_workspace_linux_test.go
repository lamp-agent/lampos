//go:build linux

package guestd

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestAgentDirectoriesOnOnePersonalComputer(t *testing.T) {
	state, work := guestJobDirs(t)
	cfg := Config{InstanceID: "instance-a", DiskID: "owner", Token: strings.Repeat("b", 40), StateDir: state, Workspace: work, EnableExec: true}
	s, c, _, _ := rpcGuest(t, cfg)
	const script = `set -eu
test "$(id -u)" = 1000
test "$PWD" = "$LAMP_WORKSPACE_ROOT/sessions/$LAMP_SESSION_ID"
test "$LAMP_AGENT_DIR" = "$LAMP_WORKSPACE_ROOT/agents/$LAMP_AGENT_ID"
printf '%s:%s' "$LAMP_AGENT_ID" "$LAMP_AGENT_VERSION" > "$LAMP_AGENT_DIR/state"
cat "$LAMP_AGENT_DIR/state"`
	q := ExecRequest{Key: "a", AgentID: "writer", AgentVersion: 3, SessionID: "a", Argv: []string{"sh", "-c", script}}
	out, j, err := runSessionJob(t.Context(), c, q)
	if err != nil || j.Status != "SUCCEEDED" || out != "writer:3" {
		t.Fatal(out, j, err)
	}
	old := q
	q.Key, q.AgentVersion = "new-revision", 4
	out, j, err = runSessionJob(t.Context(), c, q)
	if err != nil || j.Status != "SUCCEEDED" || out != "writer:4" {
		t.Fatal(out, j, err)
	}
	q.Key, q.AgentVersion = "delayed-old", 3
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale revision dispatched a new job", err)
	}
	q = old
	if receipt, err := c.AttachOrStartJob(t.Context(), q); err != nil || receipt.Status != "SUCCEEDED" {
		t.Fatal("could not reattach original completed receipt", receipt, err)
	}
	q.AgentID = "reader"
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrConflict) {
		t.Fatal("reused another agent receipt", err)
	}
	q.Key = "reader-cannot-adopt-writer-session"
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrConflict) {
		t.Fatal("agent rebinding accepted", err)
	}
	q.Key, q.SessionID, q.AgentVersion = "b", "b", 2
	out, j, err = runSessionJob(t.Context(), c, q)
	if err != nil || j.Status != "SUCCEEDED" || out != "reader:2" {
		t.Fatal(out, j, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.InstanceID = "instance-b"
	_, c, _, _ = rpcGuest(t, cfg)
	if err := c.WriteFile(t.Context(), "agents/shadow", strings.NewReader("not a directory")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("RPC overwrote managed agent entry", err)
	}
	q.Key, q.SessionID, q.AgentID, q.AgentVersion = "c", "c", "writer", 4
	q.Argv = []string{"sh", "-ec", `cat "$LAMP_AGENT_DIR/state" "$LAMP_WORKSPACE_ROOT/agents/reader/state"`}
	out, j, err = runSessionJob(t.Context(), c, q)
	if err != nil || j.Status != "SUCCEEDED" || out != "writer:4reader:2" {
		t.Fatal("agent directories across guest restart", out, j, err)
	}
	for _, agent := range []string{"", "../sibling", "PRN"} {
		q.AgentID = agent
		if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid agent", agent, err)
		}
	}
	q.AgentID, q.AgentVersion = "writer", 0
	if _, err := c.AttachOrStartJob(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("implicit version", err)
	}
	other := t.TempDir()
	if err := os.Symlink(other, filepath.Join(work, "agents", "redirect")); err != nil {
		t.Fatal(err)
	}
	q.Key, q.SessionID, q.AgentID, q.AgentVersion = "trap", "trap", "redirect", 1
	if _, err := c.AttachOrStartJob(t.Context(), q); err == nil {
		t.Fatal("followed agent directory symlink")
	}
	if files, err := os.ReadDir(other); err != nil || len(files) != 0 {
		t.Fatal("modified symlink destination", files, err)
	}
}
