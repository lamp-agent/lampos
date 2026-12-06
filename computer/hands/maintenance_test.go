package hands

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type resetFixture struct {
	*Mock
	failed bool
	resets int
}

func (m *resetFixture) ResetDesktop(ctx context.Context, r Resource) error {
	m.resets++
	if err := m.Mock.ResetDesktop(ctx, r); err != nil {
		return err
	}
	if !m.failed {
		m.failed = true
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestLocalResetRecoversBeforeNewAdmissions(t *testing.T) {
	ctx := t.Context()
	d := &resetFixture{Mock: NewMock()}
	cfg := Config{HostID: "local", Workers: 1, JobDir: t.TempDir()}
	first, err := New(ctx, cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	lease := wire.SandboxLeaseRequest{SessionID: "task", RunID: "run", Epoch: 1}
	if err := first.SandboxLease(ctx, alice, wire.LeaseAcquire, lease); err != nil {
		t.Fatal(err)
	}
	if err := first.ResetComputer(ctx, alice, "A"); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if err := first.SandboxLease(ctx, alice, wire.LeaseRelease, lease); err != nil {
		t.Fatal(err)
	}
	view, err := first.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "view"})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.ResetComputer(ctx, alice, "A"); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := first.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "release", LeaseID: view.LeaseID}); err != nil {
		t.Fatal(err)
	}
	if err := first.ResetComputer(ctx, alice, "A"); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	first.Close()
	next, err := New(ctx, cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if _, err := next.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}); err != nil {
		t.Fatal(err)
	}
	if d.resets != 2 {
		t.Fatalf("recovery did not finish before boot: %d", d.resets)
	}
	if err := next.ResetComputer(ctx, alice, "A"); err != nil {
		t.Fatal(err)
	}
	if d.resets != 2 {
		t.Fatal("replayed reset reached newly booted desktop")
	}
	if err := next.ResetComputer(ctx, bob, "A"); err != nil {
		t.Fatal(err)
	}
	ref, err := next.ref(context.Background(), alice)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := d.State(ctx, ref); err != nil || state != Running {
		t.Fatal("cross-owner replay", state, err)
	}
}
