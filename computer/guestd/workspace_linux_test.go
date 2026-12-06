//go:build linux

package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

func runSessionJob(ctx context.Context, c *Client, q ExecRequest) (string, JobReceipt, error) {
	var stdout bytes.Buffer
	job, err := c.ExecCommand(ctx, q, func(e Event) error {
		if e.Stream == "stdout" {
			_, _ = stdout.Write(e.Data)
		}
		return nil
	})
	return stdout.String(), job, err
}

func TestSharedSessionJobsAndSelectivePurge(t *testing.T) {
	state, work := guestJobDirs(t)
	cfg := Config{InstanceID: "a", DiskID: "logical", Token: strings.Repeat("a", 40), StateDir: state, Workspace: work, EnableExec: true}
	server, c, _, _ := rpcGuest(t, cfg)
	// Each job only writes after its sibling has started on the same guest.
	const script = `set -eu
test "$(id -u)" = 1000
test "$PWD" = "$LAMP_SESSION_DIR"
test "$PWD" = "$LAMP_WORKSPACE_ROOT/sessions/$LAMP_SESSION_ID"
test "$LAMP_SHARED_DIR" = "$LAMP_WORKSPACE_ROOT/shared"
test "$LAMP_ENV_DIR" = "$LAMP_WORKSPACE_ROOT/env"
touch "$LAMP_SHARED_DIR/$LAMP_SESSION_ID"
while [ ! -f "$LAMP_SHARED_DIR/ses_A" ] || [ ! -f "$LAMP_SHARED_DIR/ses_B" ]; do sleep .01; done
printf '%s' "$LAMP_SESSION_ID" > result.json
printf '%s' "$PWD"`
	ids := []string{"ses_A", "ses_B"}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q := ExecRequest{AgentID: "dot-default", AgentVersion: 1, Key: id, SessionID: id, SessionKind: "TASK_SUBSESSION", SessionTitle: "产物 " + id, Argv: []string{"sh", "-c", script}, TimeoutMS: 8000}
			out, receipt, err := runSessionJob(t.Context(), c, q)
			if err != nil || receipt.Status != "SUCCEEDED" || out != filepath.Join(work, "sessions", id) {
				t.Errorf("session %s got %q, %+v, %v", id, out, receipt, err)
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	q := ExecRequest{AgentID: "dot-default", AgentVersion: 1, Key: "inspect", SessionID: "ses_B", Argv: []string{"sh", "-c", `cat ../ses_A/result.json result.json; cat ../index.json`}}
	out, receipt, err := runSessionJob(t.Context(), c, q)
	prefix := "ses_Ases_B"
	var index []sessionEntry
	if err != nil || receipt.Status != "SUCCEEDED" || !strings.HasPrefix(out, prefix) || json.Unmarshal([]byte(strings.TrimPrefix(out, prefix)), &index) != nil || len(index) != 2 {
		t.Fatalf("inspect failed %q, %+v, %v", out, receipt, err)
	}
	for i, id := range ids {
		if index[i].ID != id || index[i].Title != "产物 "+id || index[i].Kind != "TASK_SUBSESSION" || index[i].UpdatedAt.IsZero() {
			t.Fatal(index)
		}
	}
	// Session directory entries and the discoverable index are daemon-managed.
	q.Key, q.Argv = "check-index", []string{"sh", "-c", "test ! -w ../index.json && test ! -w .."}
	_, receipt, err = runSessionJob(t.Context(), c, q)
	if err != nil || receipt.Status != "SUCCEEDED" {
		t.Fatal(receipt, err)
	}
	if err = c.WriteFile(t.Context(), "sessions/index.json", strings.NewReader("[]")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if err = c.EnsureSession(t.Context(), "ses_a", "", "", "dot-default", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}

	q.Key, q.SessionID, q.Argv = "hold", "ses_A", []string{"sh", "-c", "while [ ! -f release ]; do sleep .01; done"}
	job, err := c.AttachOrStartJob(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PurgeSession(t.Context(), "ses_A"); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("purged running job: %v", err)
	}
	if err = c.WriteFile(t.Context(), "sessions/ses_A/release", strings.NewReader("done")); err != nil {
		t.Fatal(err)
	}
	if err = c.StreamJob(t.Context(), job.ID, 0, func(Event) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = c.PurgeSession(t.Context(), "ses_A"); err != nil {
			t.Fatal(err)
		}
	}
	if err = c.EnsureSession(t.Context(), "ses_A", "", "", "dot-default", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("recreated archived directory", err)
	}
	q.SessionTitle = "renamed later"
	replay, err := c.AttachOrStartJob(t.Context(), q)
	if err != nil || replay.ID != job.ID || replay.Status != "SUCCEEDED" {
		t.Fatal("completed job reattach", replay, err)
	}

	if _, err := os.Lstat(filepath.Join(work, "sessions", "ses_A")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for _, key := range []string{"sessions/ses_B/result.json", "shared/ses_A", "shared/ses_B"} {
		if _, err := c.Stat(t.Context(), key); err != nil {
			t.Fatal(key, err)
		}
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.InstanceID = "b"
	_, fresh, _, _ := rpcGuest(t, cfg)
	data, err := fresh.ReadFile(t.Context(), "sessions/index.json")
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(data)
	data.Close()
	if err != nil || json.Unmarshal(b, &index) != nil || len(index) != 1 || index[0].ID != "ses_B" {
		t.Fatal(string(b), err)
	}
	if err = fresh.EnsureSession(t.Context(), "ses_A", "", "", "dot-default", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("lost purge on reboot", err)
	}
}

func TestNativeSharedSessionPortableArchive(t *testing.T) {
	_, work := guestJobDirs(t)
	root := filepath.Dir(work)
	cfg := Config{InstanceID: "archive", Token: strings.Repeat("x", 40), Workspace: work, StateDir: filepath.Join(root, ".lamp-state"), EnableExec: true}
	s, c, _, _ := rpcGuest(t, cfg)
	if err := c.EnsureSession(t.Context(), "ses_A", "TASK_SUBSESSION", "标题", "dot-default", 1); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteFile(t.Context(), "sessions/ses_A/result", strings.NewReader("keep")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var portable bytes.Buffer
	if err := snapshot.PackGuest(t.Context(), root, &portable, snapshot.Limits{}); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if err := snapshot.Unpack(t.Context(), &portable, dest, snapshot.Limits{}); err != nil {
		t.Fatal(err)
	}
	cfg.InstanceID, cfg.DiskID = "restored", "archive"
	cfg.Workspace, cfg.StateDir = filepath.Join(dest, "workspace"), filepath.Join(dest, ".lamp-state")
	_, restored, _, _ := rpcGuest(t, cfg)
	body, err := restored.ReadFile(t.Context(), "sessions/ses_A/result")
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(b) != "keep" {
		t.Fatal(string(b), err)
	}
	body, err = restored.ReadFile(t.Context(), "sessions/index.json")
	if err != nil {
		t.Fatal(err)
	}
	b, err = io.ReadAll(body)
	body.Close()
	var entries []sessionEntry
	if err != nil || json.Unmarshal(b, &entries) != nil || len(entries) != 1 || entries[0].Title != "标题" {
		t.Fatal(string(b), err)
	}
}

func TestExecutionRequiresSession(t *testing.T) {
	state, work := guestJobDirs(t)
	_, c, _, _ := rpcGuest(t, Config{InstanceID: "unscoped", Token: strings.Repeat("c", 40), Workspace: work, StateDir: state, EnableExec: true})
	_, err := c.AttachOrStartJob(t.Context(), ExecRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Key: "no-session", Argv: []string{"true"}})
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("job without session: %v", err)
	}
}

func TestRestoreRejectsMissingIndexWithPopulatedSessions(t *testing.T) {
	state, work := guestJobDirs(t)
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(work, "sessions"), 0755); err != nil {
		t.Fatal(err)
	}
	userFile := filepath.Join(work, "sessions", "contents")
	if err := os.WriteFile(userFile, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := newSessionWorkspace(work, state, true)
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("missing index on populated disk: %v", err)
	}
	if got, err := os.ReadFile(userFile); err != nil || string(got) != "keep" {
		t.Fatalf("changed pre-existing work: %q %v", got, err)
	}
}
