package pgstore

import (
	"context"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestTenantDispatchAcrossReplicas(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	storetest.ExerciseTenantDispatch(t, a, b, func(id string) { expireCrashTestLease(t, a, id) })
}

func TestPostgresDispatchSkipsBusyTenant(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(contracts.WithDispatchLimits(t.Context(), 1, 1), 5*time.Second)
	defer cancel()
	for _, tenant := range []string{"busy", "ready"} {
		child, run := storetest.DispatchParent(t, ctx, a, api.Scope{TenantID: tenant, UserID: contracts.NewID()})(harness.Queued)
		if _, err := a.CreateChildRun(ctx, child, run); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	limits, err := contracts.ChildLimits(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := pgLockDispatch(ctx, tx, "busy", limits, false); err != nil || !ok {
		t.Fatal("lock", err)
	}
	r, err := b.ClaimRun(ctx, "B", time.Minute)
	if err != nil || r == nil || r.Owner.TenantID != "ready" {
		t.Fatal("one tenant stalled the fleet", r, err)
	}
}

func TestPostgresDispatchRacingClaims(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(contracts.WithDispatchCapacity(t.Context(), 2, 4, 3), 10*time.Second)
	defer cancel()
	for _, tenant := range []string{"first", "second"} {
		for range 4 {
			child, run := storetest.DispatchParent(t, ctx, a, api.Scope{TenantID: tenant, UserID: contracts.NewID()})(harness.Queued)
			if _, err := a.CreateChildRun(ctx, child, run); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Each challenger has an independent SQL transaction. A losing SKIP
	// LOCKED claim may return no work, so run another wave after commit.
	const challengers = 8
	type result struct {
		run *contracts.Run
		err error
	}
	seen := make(map[string]bool)
	active := make(map[string]int)
	for range 4 {
		start := make(chan struct{})
		done := make(chan result, challengers)
		for i := range challengers {
			db := []*Postgres{a, b}[i%2]
			go func() {
				<-start
				r, err := db.ClaimRun(ctx, contracts.NewID(), time.Minute)
				done <- result{r, err}
			}()
		}
		close(start)
		for range challengers {
			result := <-done
			if result.err != nil {
				t.Error(result.err)
				continue
			}
			if r := result.run; r != nil {
				active[r.Owner.TenantID]++
				if seen[r.ID] || active[r.Owner.TenantID] > 2 {
					t.Error("duplicate claim or tenant ceiling exceeded")
				}
				seen[r.ID] = true
			}
		}
	}
	if len(seen) != 3 || len(active) != 2 {
		t.Fatalf("fleet admitted %d leases across %d tenants, want 3 across 2", len(seen), len(active))
	}
}
