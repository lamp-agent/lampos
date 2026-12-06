package cluster

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
)

type bundleTestNodes struct {
	*testGuests
	digests  []string
	owner    api.Scope
	workerID string
	fail     bool
}

func (n *bundleTestNodes) EnsureSkillBundle(ctx context.Context, spec drivers.Spec, digest string) error {
	n.owner = spec.Owner
	n.digests = append(n.digests, digest)
	if n.fail {
		return errors.New("injection unavailable")
	}
	return nil
}

func (n *bundleTestNodes) EnsureWorkerSkillBundle(ctx context.Context, w scheduler.Worker, digest string) error {
	n.workerID = w.ID
	n.digests = append(n.digests, digest)
	return nil
}

func TestBundleIsInstalledOnTheSelectedGuestBeforeSessionCommand(t *testing.T) {
	n := &bundleTestNodes{testGuests: &testGuests{t: t}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.addr = l.Addr().String()
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	s := http.Server{Handler: http.HandlerFunc(n.serve), Protocols: p}
	go s.Serve(l)
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "a", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
		t.Fatal(err)
	}
	m, err := lifecycle.New(lifecycle.Config{Nodes: n, Repository: lifecycle.NewMemory(), Allocator: fleet})
	if err != nil {
		t.Fatal(err)
	}
	h := Hands{Manager: m, Pool: n, Nodes: n}
	owner := api.Scope{TenantID: "one", UserID: "one"}
	q := wire.RunRequest{AgentID: "research", AgentVersion: 4, Skill: "demo", BundleDigest: "sha256:" + strings.Repeat("d", 64), Path: "scripts/read.py", Stdin: []byte(`{"x":1}`), Args: []string{"a b"}, Env: map[string]string{"LAMP_SKILL_MODE": "demo"}, SessionID: "task", SessionTitle: "Demo", SessionKind: "TASK_SUBSESSION"}
	for _, lane := range []string{wire.WorkerLane, wire.PersonalLane} {
		q.Lane = lane
		for _, badDigest := range []string{"", "incorrect"} {
			invalid := q
			invalid.BundleDigest = badDigest
			if _, err := h.Run(ctx, owner, "invalid", invalid); !errors.Is(err, api.ErrInvalid) {
				t.Fatalf("%s accepted an invalid bundle reference: %v", lane, err)
			}
		}
		if _, err := h.Run(ctx, owner, "bundle-"+lane, q); err != nil {
			t.Fatal(err)
		}
	}
	n.fail = true
	if _, err := h.Run(ctx, owner, "no-dispatch-on-failure", q); err == nil {
		t.Fatal("executed without a verified install")
	}
	if len(n.digests) != 3 || n.owner != owner || n.workerID != "single-use" {
		t.Fatal(n.digests, n.owner, n.workerID)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.requests) != 2 {
		t.Fatalf("unexpected dispatches: %v", n.requests)
	}
	for _, cmd := range n.requests {
		if cmd.Skill == nil || cmd.Skill.Name != q.Skill || cmd.Skill.Digest != q.BundleDigest || cmd.Skill.Path != q.Path ||
			len(cmd.Argv) != 0 || len(cmd.Skill.Args) != 1 || cmd.Skill.Args[0] != "a b" || cmd.Skill.Env["LAMP_SKILL_MODE"] != "demo" || string(cmd.Stdin) != string(q.Stdin) ||
			cmd.AgentID != q.AgentID || cmd.AgentVersion != q.AgentVersion || cmd.SessionID != q.SessionID || cmd.SessionTitle != q.SessionTitle || cmd.SessionKind != q.SessionKind {
			t.Fatal("digest-only guest request lost its scope, args or input", cmd)
		}
	}
}
