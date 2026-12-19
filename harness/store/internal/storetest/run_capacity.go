package storetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func DispatchParent(t *testing.T, ctx context.Context, a RunRepository, o api.Scope) func(harness.DispatchMode) (harness.Session, contracts.Run) {
	t.Helper()
	_, parent, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	source, err := a.AppendEvent(ctx, harness.SessionEvent{ID: contracts.NewID(), Owner: o, SessionID: parent.ID, DotID: parent.DotID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = source.Seq
	return func(mode harness.DispatchMode) (harness.Session, contracts.Run) {
		t.Helper()
		child, err := harness.Spawn(parent, source, contracts.NewID())
		if err != nil {
			t.Fatal(err)
		}
		return child, contracts.Run{ID: contracts.NewID(), SessionID: child.ID, Owner: o, Mode: mode, Input: []byte(`{"text":"work"}`)}
	}
}

func ExerciseTenantDispatch(t *testing.T, a, b RunRepository, expire func(string)) {
	t.Helper()
	ctx := contracts.WithDispatchLimits(t.Context(), 2, 3)
	owner := api.Scope{TenantID: "busy", UserID: contracts.NewID()}
	newChild := DispatchParent(t, ctx, a, owner)
	admit := func(child harness.Session, input contracts.Run) contracts.Run {
		t.Helper()
		r, err := a.CreateChildRun(ctx, child, input)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	one := admit(newChild(harness.Queued))
	two := admit(newChild(harness.Queued))
	other := DispatchParent(t, ctx, b, api.Scope{TenantID: "busy", UserID: contracts.NewID()})
	three := admit(other(harness.Queued))
	child, input := other(harness.Queued)
	if _, err := b.CreateChildRun(ctx, child, input); !errors.Is(err, api.ErrConflict) {
		t.Fatal("tenant queue overflow", err)
	}
	four := admit(DispatchParent(t, ctx, b, api.Scope{TenantID: "quiet", UserID: contracts.NewID()})(harness.Queued))
	claim := func(db RunRepository, want contracts.Run) contracts.Run {
		t.Helper()
		r, err := db.ClaimRun(ctx, contracts.NewID(), time.Minute)
		if err != nil || r == nil || r.ID != want.ID {
			t.Fatalf("claim %s: %+v %v", want.ID, r, err)
		}
		return *r
	}
	first := claim(a, one)
	// A tenant without active work wins the next slot. Queued siblings
	// stay ordered even when another parent in the same tenant can run.
	claim(b, four)
	claim(b, three)
	bound, err := traffic.WithContext(ctx, traffic.Compartment{TenantID: owner.TenantID, UserID: owner.UserID, Class: traffic.Live})
	if err != nil {
		t.Fatal(err)
	}
	child, input = newChild(harness.Immediate)
	if _, err := b.CreateChildRun(bound, child, input); !errors.Is(err, api.ErrConflict) {
		t.Fatal("a bound request ignored a different user in its tenant", err)
	}
	if next, err := b.ClaimRun(ctx, "extra", time.Minute); err != nil || next != nil {
		t.Fatal("overtook a queued sibling", next, err)
	}
	expire(first.ID)
	recovered := claim(b, first)
	if recovered.LeaseEpoch != first.LeaseEpoch+1 {
		t.Fatal("takeover did not advance the lease")
	}
	if _, err := a.CommitRunStep(ctx, first, contracts.RunStep{Status: contracts.RunCompleted}); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatal("stale owner accepted", err)
	}
	if _, err := b.CommitRunStep(ctx, recovered, contracts.RunStep{Status: contracts.RunCompleted}); err != nil {
		t.Fatal(err)
	}
	claim(a, two)
}
