package chaos_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

func signed(t *testing.T, points ...chaos.Point) (*chaos.Gate, traffic.Compartment, string) {
	t.Helper()
	now := time.Now()
	all, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	auth := all[identity.Gateway]
	g, err := chaos.NewGate(true, auth)
	if err != nil {
		t.Fatal(err)
	}
	c, err := traffic.ForOwner("drill_test", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	var rules []string
	for _, point := range points {
		rules = append(rules, string(point))
	}
	raw, err := auth.MintChaosToken(identity.ChaosGrant{Compartment: c, FaultRules: rules}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return g, c, raw
}

func TestGateRequiresSignedExactCompartment(t *testing.T) {
	g, scope, raw := signed(t, chaos.HTTP503)
	regular, _ := traffic.ForOwner("tenant", "person")
	other, _ := traffic.ForOwner("drill_other", scope.UserID)
	disabled, _ := chaos.NewGate(false, nil)
	for _, tc := range []struct {
		g     *chaos.Gate
		c     traffic.Compartment
		token string
	}{
		{disabled, scope, raw}, {g, regular, raw}, {g, other, raw}, {g, scope, ""}, {g, scope, "untrusted"},
	} {
		if ctx, err := tc.g.Admit(t.Context(), tc.c, tc.token); !errors.Is(err, api.ErrForbidden) || ctx != nil {
			t.Fatalf("invalid admission: %v", err)
		}
	}
	ctx, err := g.Admit(t.Context(), scope, raw)
	if err != nil {
		t.Fatal(err)
	}
	if chaos.TakeFor(ctx, "tenant", scope.UserID, chaos.HTTP503) || chaos.TakeFor(ctx, scope.TenantID, "person", chaos.HTTP503) {
		t.Fatal("rule escaped the target owner")
	}
	var fired atomic.Int32
	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if chaos.TakeFor(ctx, scope.TenantID, scope.UserID, chaos.HTTP503) {
				fired.Add(1)
			}
		}()
	}
	wg.Wait()
	if fired.Load() != 1 || chaos.Take(t.Context(), chaos.HTTP503) {
		t.Fatal("one-shot rule escaped or was lost")
	}
}

func TestRunReferenceRequiresMatchingOwnerSessionRun(t *testing.T) {
	g, c, raw := signed(t, chaos.AbortModelSaved)
	ctx, err := g.Admit(t.Context(), c, raw)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
	ref, err := g.BindRun(ctx, owner, "session", "run")
	if err != nil || ref == raw || len(ref) != 32 {
		t.Fatalf("binding: %v", err)
	}
	for _, parts := range [][2]string{{"other", "run"}, {"session", "other"}} {
		if _, err := g.ResumeRun(t.Context(), ref, owner, parts[0], parts[1]); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
	if _, err := g.ResumeRun(t.Context(), ref, api.Scope{TenantID: "tenant", UserID: "user"}, "session", "run"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	resumed, err := g.ResumeRun(t.Context(), ref, owner, "session", "run")
	if err != nil || !errors.Is(chaos.Check(resumed, chaos.AbortModelSaved), chaos.ErrCheckpoint) {
		t.Fatal("lost signed worker binding", err)
	}
	if chaos.Check(ctx, chaos.AbortModelSaved) != nil {
		t.Fatal("worker did not consume original rule")
	}
	g.ForgetRun(ref)
	resumed, err = g.ResumeRun(t.Context(), ref, owner, "session", "run")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := chaos.VerifiedDeadline(resumed); ok {
		t.Fatal("removed grant reattached")
	}
}

func TestFaultPointsClassifyAndRespectCancellation(t *testing.T) {
	points := []chaos.Point{chaos.HTTP429, chaos.HTTP503, chaos.ValkeyDown, chaos.ArtifactLatency, chaos.EnricherStall, chaos.SandboxWakeFail}
	g, c, raw := signed(t, points...)
	ctx, err := g.Admit(t.Context(), c, raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, point := range points {
		got := chaos.Check(ctx, point)
		want := fault.TransientUpstream
		if point == chaos.HTTP429 {
			want = fault.CapacityExhausted
		}
		if got == nil || fault.Classify(got).Category() != want || chaos.Check(ctx, point) != nil {
			t.Fatal(point, got)
		}
	}
	ctx, err = g.Admit(t.Context(), c, raw)
	if err != nil {
		t.Fatal(err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if chaos.Take(canceled, chaos.EnricherStall) || !chaos.Take(ctx, chaos.EnricherStall) {
		t.Fatal("canceled work spent the rule")
	}
}
