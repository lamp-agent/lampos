package hands

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestTimedOutGuestOperationPreservesOtherHolders(t *testing.T) {
	s := fixture(t, &observed{Mock: NewMock(), wait: true}, Config{ReapInterval: time.Hour})
	ctx := context.WithValue(t.Context(), requestSessionKey{}, "primary-alice")
	q := wire.SandboxLeaseRequest{SessionID: "session_B", RunID: "background", Epoch: 1}
	if err := s.SandboxLease(ctx, alice, wire.LeaseAcquire, q); err != nil {
		t.Fatal(err)
	}
	view, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "takeover"})
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.OpenStream(ctx, alice, "primary-alice", view.LeaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	req := script(t, s)
	req.Lane, req.TimeoutMS = wire.PersonalLane, 30
	if _, err := s.Run(ctx, alice, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	verify := func(refs int) {
		t.Helper()
		state, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
		if err != nil || state.State != Running || state.ActiveLeaseCount != refs {
			t.Fatal(state, err)
		}
	}
	verify(2)
	if _, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "pause"}); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := s.SandboxLease(ctx, alice, wire.LeaseRelease, q); err != nil {
		t.Fatal(err)
	}
	s.reap(time.Now())
	verify(1)
	if _, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "stop"}); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if err := holder.Close(); err != nil {
		t.Fatal(err)
	}
	s.reap(time.Now())
	state, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
	if err != nil || state.State != Stopped || state.ActiveLeaseCount != 0 {
		t.Fatal(state, err)
	}
}
