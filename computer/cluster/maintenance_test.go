package cluster

import (
	"bytes"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

func TestHandsSelectivePurgeAndResetThroughNodeAndGuest(t *testing.T) {
	ctx := t.Context()
	key := bytes.Repeat([]byte{21}, 32)
	d, err := mock.New(t.TempDir(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	archive, err := snapshot.New(snapshot.NewMemory(), "test-bucket", snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	a, err := node.New(node.Config{ID: "a", StateDir: t.TempDir(), GuestKey: key, Personal: d, Workers: d, Archive: archive})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	n := httptest.NewServer(node.Handler(a, "node-fixture"))
	defer n.Close()
	nodes, err := node.NewRemote(map[string]string{"a": n.URL}, nil, "node-fixture")
	if err != nil {
		t.Fatal(err)
	}
	defer nodes.Close()
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := fleet.Heartbeat(ctx, scheduler.Node{ID: "a", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
		t.Fatal(err)
	}
	m, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	s, err := hands.New(ctx, hands.Config{HostID: "ctrl", JobDir: t.TempDir(), Cluster: &Hands{Manager: m, Nodes: nodes}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler, err := s.Handler("hands-fixture")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(handler)
	defer httpServer.Close()
	client, err := wire.NewClient(httpServer.URL, "hands-fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	alice := api.Scope{TenantID: "tenant", UserID: "alex"}
	guest := func() *guestd.Client {
		t.Helper()
		route, err := m.Wake(ctx, alice)
		if err != nil {
			t.Fatal(err)
		}
		c, err := nodes.Guest(ctx, route)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	c := guest()
	for _, session := range []string{"ses_A", "ses_B"} {
		if err := c.EnsureSession(ctx, session, "TASK_SUBSESSION", session, "dot-default", 1); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"sessions/ses_A/note", "sessions/ses_B/note", "shared/note"} {
		if err := c.WriteFile(ctx, p, strings.NewReader(p)); err != nil {
			t.Fatal(err)
		}
	}
	exerciseSnapshotsThroughNode(t, m, guest, client, alice)
	c = guest()
	if err := m.AcquireSandboxLease(ctx, alice, "ses_B", "active-run", 1); err != nil {
		t.Fatal(err)
	}
	if err := client.PurgeWorkspace(ctx, alice, "ses_A"); err != nil {
		t.Fatal("sibling run blocked session purge", err)
	}
	if err := client.PurgeWorkspace(ctx, alice, "ses_A"); err != nil {
		t.Fatal("purge replay", err)
	}
	if _, err := c.Stat(ctx, "sessions/ses_A"); err == nil {
		t.Fatal("purged directory still visible")
	}
	if err := c.EnsureSession(ctx, "ses_A", "TASK_SUBSESSION", "", "dot-default", 1); err == nil {
		t.Fatal("purged session re-created")
	}
	for _, p := range []string{"sessions/ses_B/note", "shared/note"} {
		body, err := c.ReadFile(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(body)
		body.Close()
		if err != nil || string(data) != p {
			t.Fatal("surviving file changed", p, err)
		}
	}
	if err := client.ResetComputer(ctx, alice, "reset-A"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("reset with live run", err)
	}
	if err := m.ReleaseSandboxLease(ctx, alice, "ses_B", "active-run", 1); err != nil {
		t.Fatal(err)
	}
	if err := client.ResetComputer(ctx, alice, "reset-A"); err != nil {
		t.Fatal(err)
	}
	if err := c.Health(ctx); err == nil {
		t.Fatal("old guest route survived reset")
	}
	fresh := guest()
	if _, err := fresh.Stat(ctx, "shared/note"); err == nil {
		t.Fatal("shared data survived reset")
	}
	if err := fresh.EnsureSession(ctx, "ses_A", "TASK_SUBSESSION", "", "dot-default", 1); err != nil {
		t.Fatal("reset disk retained tombstone", err)
	}
	if err := fresh.WriteFile(ctx, "shared/new", strings.NewReader("new")); err != nil {
		t.Fatal(err)
	}
	if err := client.ResetComputer(ctx, alice, "reset-A"); err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.Stat(ctx, "shared/new"); err != nil {
		t.Fatal("reset replay damaged new disk", err)
	}
}

func exerciseSnapshotsThroughNode(t *testing.T, m *lifecycle.Manager, guest func() *guestd.Client, client *wire.Client, owner api.Scope) {
	t.Helper()
	ctx := t.Context()
	c := guest()
	snapshot := func(q wire.SnapshotRequest) string {
		t.Helper()
		q.AgentID, q.AgentVersion = api.DefaultAgentID, 1
		o, err := client.WorkspaceSnapshot(ctx, owner, q)
		if err != nil || len(o.Digest) != 64 {
			t.Fatalf("snapshot %s, session %s: %v", q.Action, q.SessionID, err)
		}
		return o.Digest
	}
	read := func(session, want string) {
		t.Helper()
		r, err := c.ReadFile(ctx, "sessions/"+session+"/note")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		b, err := io.ReadAll(r)
		if err != nil || string(b) != want {
			t.Fatalf("session %q contents %q want %q: %v", session, b, want, err)
		}
	}
	base := wire.SnapshotRequest{Action: "capture", OperationID: "base", SessionID: "ses_A"}
	first := snapshot(base)
	if err := c.WriteFile(ctx, "sessions/ses_A/note", strings.NewReader("new contents")); err != nil {
		t.Fatal(err)
	}
	base.OperationID, base.PreviousDigest = "safety", first
	second := snapshot(base)
	r := wire.SnapshotRequest{Action: "restore", OperationID: "rewind", SessionID: "ses_A", TargetDigest: first, SafetyDigest: second, AgentID: api.DefaultAgentID, AgentVersion: 1}
	if err := m.AcquireSandboxLease(ctx, owner, "ses_B", "writing-run", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WorkspaceSnapshot(ctx, owner, r); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("concurrent sibling run allowed rewind: %v", err)
	}
	if err := m.ReleaseSandboxLease(ctx, owner, "ses_B", "writing-run", 1); err != nil {
		t.Fatal(err)
	}
	snapshot(r)
	read("ses_A", "sessions/ses_A/note")
	snapshot(wire.SnapshotRequest{Action: "clone", OperationID: "fork-test", SessionID: "branch", SourceSessionID: "ses_A", TargetDigest: first})
	read("branch", "sessions/ses_A/note")
	if err := m.Evict(ctx, owner); err != nil {
		t.Fatalf("evict volume with private snapshot history: %v", err)
	}
	r.OperationID, r.SessionID, r.SourceSessionID, r.TargetDigest, r.SafetyDigest = "ancestor", "branch", "ses_A", second, first
	snapshot(r)
	c = guest()
	read("branch", "new contents")
	read("ses_A", "sessions/ses_A/note")
}
