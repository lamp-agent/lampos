package lifecycle

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestSpeculativeHoldAcrossReplicas(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		db := NewMemory()
		exerciseSpeculativeHold(t, db, db)
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := postgresReplicas(t)
		exerciseSpeculativeHold(t, a, b)
	})
}

func exerciseSpeculativeHold(t *testing.T, a, b Repository) {
	t.Helper()
	ctx := t.Context()
	first, fleet, nodes, now := testController(t, a)
	second := *first
	second.cfg.Repository = b
	check := func(tier Tier, held bool) Record {
		t.Helper()
		r, err := second.Get(ctx, testOwner)
		if err != nil || r.Tier != tier || r.Phase != "" || r.SpeculativeUntil.IsZero() == held || r.ActiveLeaseCount != 0 {
			t.Fatalf("want %s held=%t with no real visit, got %+v, %v", tier, held, r, err)
		}
		return r
	}
	wake := func(m *Manager, ttl time.Duration) {
		t.Helper()
		if ok, err := m.WakeSpeculatively(ctx, testOwner, ttl); !ok || err != nil {
			t.Fatalf("wake refused: %t, %v", ok, err)
		}
	}
	advance := func(d time.Duration) {
		t.Helper()
		*now = now.Add(d)
		if err := second.Reap(ctx); err != nil {
			t.Fatal(err)
		}
	}
	wake(first, 0)
	hot := check(Hot, true)
	if !hot.SpeculativeUntil.Equal(now.Add(90 * time.Second)) {
		t.Fatal("wrong default hold", hot.SpeculativeUntil)
	}
	// A hold may span the ordinary one-minute idle timeout. Repeating a
	// prewarm on another replica must not start a new lease or slide expiry.
	advance(70 * time.Second)
	wake(&second, wire.MaxSpeculativeHoldTTL)
	if r := check(Hot, true); !r.SpeculativeUntil.Equal(hot.SpeculativeUntil) || nodes.launches != 1 {
		t.Fatal("draft extended the original hold or started another carrier")
	}
	advance(20 * time.Second)
	if r := check(Cold, false); r.Snapshot == nil || r.Current.NodeID != "" || len(nodes.files) != 0 {
		t.Fatal("abandoned cold wake retained a carrier or lost its backup")
	}
	for _, n := range mustFleet(t, fleet) {
		if n.Reservations != 0 {
			t.Fatal("abandoned wake retained capacity")
		}
	}
	if _, err := first.Wake(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if err := first.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	warm := check(Warm, false)
	wake(first, time.Second)
	advance(time.Second)
	if r := check(Warm, false); r.Current != warm.Current || nodes.resumes != 1 {
		t.Fatal("pre-existing warm cache was replaced")
	}
	// The clock is deliberately identical at speculative and real admission.
	wake(first, time.Second)
	if err := second.AcquireSandboxLease(ctx, testOwner, "session", "run", 1); err != nil {
		t.Fatal(err)
	}
	advance(2 * time.Second)
	if err := second.ReleaseSandboxLease(ctx, testOwner, "session", "run", 1); err != nil {
		t.Fatal(err)
	}
	check(Hot, false)
	wake(first, time.Millisecond)
	advance(2 * time.Second)
	check(Hot, false)
	advance(time.Minute)
	check(Warm, false)
}

func TestSpeculativeWakeShedsWithoutDeferredDispatch(t *testing.T) {
	ctx := t.Context()
	m, fleet, nodes, now := testController(t, NewMemory())
	for _, ttl := range []time.Duration{time.Microsecond, wire.MaxSpeculativeHoldTTL + time.Second} {
		if ok, err := m.WakeSpeculatively(ctx, testOwner, ttl); ok || !errors.Is(err, api.ErrInvalid) {
			t.Fatal(ok, err)
		}
	}
	setPressure := func(high bool) {
		for _, n := range mustFleet(t, fleet) {
			n.MemoryPressure = high
			if err := fleet.Heartbeat(ctx, n.Node); err != nil {
				t.Fatal(err)
			}
		}
	}
	setPressure(true)
	if ok, err := m.WakeSpeculatively(ctx, testOwner, 0); ok || err != nil {
		t.Fatal("overloaded node accepted draft", ok, err)
	}
	setPressure(false)
	*now = now.Add(time.Second)
	if err := m.Reap(ctx); err != nil || nodes.launches != 0 {
		t.Fatal("reaper dispatched a shed wake", err)
	}
	setPressure(true)
	if _, err := m.Wake(ctx, testOwner); err != nil {
		t.Fatal("real admission denied", err)
	}
	if err := m.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.WakeSpeculatively(ctx, testOwner, 0); ok || err != nil || nodes.resumes != 0 {
		t.Fatal("overloaded warm node resumed", ok, err)
	}
}

func TestSpeculativeLostBootReceiptDoesNotResurrectCarrier(t *testing.T) {
	ctx := t.Context()
	repo := NewMemory()
	m, fleet, nodes, now := testController(t, &failPublish{Repository: repo, once: true})
	if accepted, err := m.WakeSpeculatively(ctx, testOwner, time.Second); accepted || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(accepted, err)
	}
	second := *m
	second.cfg.Repository = repo
	if err := second.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Second)
	if err := second.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := second.Get(ctx, testOwner)
	if err != nil || r.Tier != Cold || r.Phase != "" || !r.SpeculativeUntil.IsZero() || nodes.launches != 1 || len(nodes.files) != 0 {
		t.Fatal("expired unpublished boot survived takeover", r, err)
	}
	for _, n := range mustFleet(t, fleet) {
		if n.Reservations != 0 {
			t.Fatal("unpublished boot leaked a reservation")
		}
	}
}
