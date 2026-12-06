package hands

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestLocalSpeculativeWakeExpiresWithoutAJob(t *testing.T) {
	ctx := t.Context()
	high := false
	s := fixture(t, NewMock(), Config{IdleTimeout: time.Hour, ReapInterval: time.Hour, MemoryPressure: func() bool { return high }})
	status := func(owner api.Scope, want string) {
		t.Helper()
		out, err := s.Desktop(ctx, owner, wire.DesktopRequest{Action: "status"})
		if err != nil || out.State != want || out.ActiveLeaseCount != 0 {
			t.Fatal(out, err)
		}
	}
	bound := context.WithValue(ctx, requestSessionKey{}, "alice-room")
	if ok, err := s.WakeSpeculatively(bound, alice, "other", 0); ok || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("incorrect session admitted", ok, err)
	}
	for _, ttl := range []time.Duration{time.Nanosecond, wire.MaxSpeculativeHoldTTL + time.Millisecond} {
		if ok, err := s.WakeSpeculatively(ctx, alice, "alice-room", ttl); ok || !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid hold admitted", ok, err)
		}
	}
	high = true
	if ok, err := s.WakeSpeculatively(ctx, alice, "alice-room", 0); err != nil || ok {
		t.Fatal("high pressure did not shed", ok, err)
	}
	status(alice, Stopped)
	high = false
	before := time.Now()
	if ok, err := s.WakeSpeculatively(bound, alice, "alice-room", 0); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := s.WakeSpeculatively(ctx, alice, "second-room", wire.MaxSpeculativeHoldTTL); err != nil || !ok {
		t.Fatal(ok, err)
	}
	status(alice, Running)
	status(bob, Stopped)
	s.reap(before.Add(89 * time.Second))
	status(alice, Running)
	s.reap(time.Now().Add(90 * time.Second))
	status(alice, Stopped)
	for _, action := range []string{"start", "pause"} {
		if _, err := s.Desktop(ctx, alice, wire.DesktopRequest{Action: action}); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.WakeSpeculatively(ctx, alice, "alice-room", time.Second); err != nil || !ok {
		t.Fatal(ok, err)
	}
	status(alice, Running)
	s.reap(time.Now().Add(time.Second))
	status(alice, Paused)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.leases) != 0 || len(s.desks) != 0 || s.activeDesktops != 0 {
		t.Fatal("speculative wake leaked a lease or slot")
	}
}

func TestLocalCommittedVisitCanReclaimSpeculativeCapacity(t *testing.T) {
	ctx := t.Context()
	s := fixture(t, NewMock(), Config{MaxDesktops: 1, ReapInterval: time.Hour, MemoryPressure: func() bool { return false }})
	if ok, err := s.WakeSpeculatively(ctx, alice, "draft", 0); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := s.WakeSpeculatively(ctx, bob, "another-draft", 0); ok || err != nil {
		t.Fatal("draft displaced another hold", ok, err)
	}
	out, err := s.Desktop(ctx, bob, wire.DesktopRequest{Action: "start"})
	if err != nil || out.State != Running {
		t.Fatal("real visit waited on an abandoned draft", out, err)
	}
	out, err = s.Desktop(ctx, alice, wire.DesktopRequest{Action: "status"})
	if err != nil || out.State != Stopped {
		t.Fatal("draft carrier still running", out, err)
	}
	if _, err := s.Desktop(ctx, alice, wire.DesktopRequest{Action: "start"}); !errors.Is(err, ErrCapacity) {
		t.Fatal("real guest lost its slot", err)
	}
}

func TestLocalRealLeaseAdoptsSpeculativeWake(t *testing.T) {
	ctx := t.Context()
	s := fixture(t, NewMock(), Config{IdleTimeout: time.Hour, ReapInterval: time.Hour, MemoryPressure: func() bool { return false }})
	if ok, err := s.WakeSpeculatively(ctx, alice, "alice-room", time.Second); err != nil || !ok {
		t.Fatal(ok, err)
	}
	q := wire.SandboxLeaseRequest{SessionID: "other-room", RunID: "run", Epoch: 1}
	if err := s.SandboxLease(ctx, alice, wire.LeaseAcquire, q); err != nil {
		t.Fatal(err)
	}
	if err := s.SandboxLease(ctx, alice, wire.LeaseRelease, q); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.WakeSpeculatively(ctx, alice, "alice-room", time.Second); err != nil || !ok {
		t.Fatal(ok, err)
	}
	s.reap(time.Now().Add(time.Minute))
	out, err := s.Desktop(ctx, alice, wire.DesktopRequest{Action: "status"})
	if err != nil || out.State != Running || out.ActiveLeaseCount != 0 {
		t.Fatal("draft expiry interrupted an adopted guest", out, err)
	}
}
