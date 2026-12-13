package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
)

func TestMemoryDurableChildCapacity(t *testing.T) {
	db := NewMemory()
	exerciseChildCapacity(t, db, db)
}

func TestPostgresDurableChildCapacity(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseChildCapacity(t, a, b)
}

func dispatchParent(t *testing.T, ctx context.Context, a runRepository, o api.Scope) func(harness.DispatchMode) (harness.Session, Run) {
	t.Helper()
	_, parent, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	source, err := a.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, SessionID: parent.ID, DotID: parent.DotID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = source.Seq
	return func(mode harness.DispatchMode) (harness.Session, Run) {
		t.Helper()
		child, err := harness.Spawn(parent, source, newID())
		if err != nil {
			t.Fatal(err)
		}
		return child, Run{ID: newID(), SessionID: child.ID, Owner: o, Mode: mode, Input: []byte(`{"text":"work"}`)}
	}
}

func exerciseChildCapacity(t *testing.T, a, b runRepository) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = WithDispatchLimits(ctx, 1, 2)
	// Separate owners share the tenant budget independently of per-parent FIFO.
	newChild := func(mode harness.DispatchMode) (harness.Session, Run) {
		t.Helper()
		return dispatchParent(t, ctx, a, api.Scope{TenantID: "capacity", UserID: newID()})(mode)
	}
	one, oneInput := newChild(harness.Immediate)
	two, twoInput := newChild(harness.Immediate)
	type admission struct {
		child harness.Session
		input Run
		err   error
	}
	start := make(chan struct{})
	replies := make(chan admission, 2)
	for i, c := range []admission{{child: one, input: oneInput}, {child: two, input: twoInput}} {
		node := []runRepository{a, b}[i]
		go func() { <-start; _, c.err = node.CreateChildRun(ctx, c.child, c.input); replies <- c }()
	}
	close(start)
	first, second := <-replies, <-replies
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || !errors.Is(second.err, api.ErrConflict) {
		t.Fatal("oversubscribed worker slot", first.err, second.err)
	}
	if _, err := a.Get(ctx, second.input.Owner, second.child.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("orphan child after failed reservation", err)
	}
	if _, err := b.CreateChildRun(ctx, first.child, first.input); err != nil {
		t.Fatal("lost idempotency under capacity pressure", err)
	}

	var waiting []Run
	for i := 0; i < 3; i++ {
		child, input := newChild(harness.Queued)
		r, err := a.CreateChildRun(ctx, child, input)
		if i == 2 {
			if !errors.Is(err, api.ErrConflict) {
				t.Fatal("unbounded queue", err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			waiting = append(waiting, r)
		}
	}
	for _, want := range []string{first.input.ID, waiting[0].ID, waiting[1].ID} {
		claimed, err := a.ClaimRun(ctx, "A", time.Minute)
		if err != nil || claimed == nil || claimed.ID != want {
			t.Fatalf("claim %s: %+v %v", want, claimed, err)
		}
		if next, err := b.ClaimRun(ctx, "B", time.Minute); err != nil || next != nil {
			t.Fatalf("second runtime exceeded reserved capacity: %+v %v", next, err)
		}
		if _, err := a.CommitRunStep(ctx, *claimed, RunStep{Status: RunCompleted}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTenantDispatchAcrossReplicas(t *testing.T) {
	check := func(t *testing.T, a, b runRepository, expire func(Run)) {
		ctx := WithDispatchLimits(t.Context(), 2, 3)
		owner := api.Scope{TenantID: "busy", UserID: newID()}
		newChild := dispatchParent(t, ctx, a, owner)
		admit := func(child harness.Session, input Run) Run {
			t.Helper()
			r, err := a.CreateChildRun(ctx, child, input)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		one := admit(newChild(harness.Queued))
		two := admit(newChild(harness.Queued))
		other := dispatchParent(t, ctx, b, api.Scope{TenantID: "busy", UserID: newID()})
		three := admit(other(harness.Queued))
		child, input := other(harness.Queued)
		if _, err := b.CreateChildRun(ctx, child, input); !errors.Is(err, api.ErrConflict) {
			t.Fatal("tenant queue overflow", err)
		}
		four := admit(dispatchParent(t, ctx, b, api.Scope{TenantID: "quiet", UserID: newID()})(harness.Queued))
		claim := func(db runRepository, want Run) Run {
			t.Helper()
			r, err := db.ClaimRun(ctx, newID(), time.Minute)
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
		expire(first)
		recovered := claim(b, first)
		if recovered.LeaseEpoch != first.LeaseEpoch+1 {
			t.Fatal("takeover did not advance the lease")
		}
		if _, err := a.CommitRunStep(ctx, first, RunStep{Status: RunCompleted}); !errors.Is(err, ErrStaleLeaseFence) {
			t.Fatal("stale owner accepted", err)
		}
		if _, err := b.CommitRunStep(ctx, recovered, RunStep{Status: RunCompleted}); err != nil {
			t.Fatal(err)
		}
		claim(a, two)
	}
	t.Run("memory", func(t *testing.T) {
		db := NewMemory()
		check(t, db, db, func(r Run) {
			db.mu.Lock()
			defer db.mu.Unlock()
			r.LeaseExpiresAt = time.Now().Add(-time.Second)
			db.runs[r.ID] = r
		})
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := isolatedDispatchPools(t)
		check(t, a, b, func(r Run) { expireCrashTestLease(t, a, r.ID) })
	})
}

func TestDispatchClusterLimitAndDrillPools(t *testing.T) {
	check := func(t *testing.T, a, b runRepository) {
		ctx := WithDispatchCapacity(t.Context(), 3, 3, 1)
		newChild := dispatchParent(t, ctx, a, api.Scope{TenantID: "old", UserID: newID()})
		queued, q := newChild(harness.Queued)
		if _, err := a.CreateChildRun(ctx, queued, q); err != nil {
			t.Fatal(err)
		}
		immediate, first := dispatchParent(t, ctx, b, api.Scope{TenantID: "new", UserID: newID()})(harness.Immediate)
		if _, err := b.CreateChildRun(ctx, immediate, first); err != nil {
			t.Fatal(err)
		}
		blocked, input := newChild(harness.Immediate)
		if _, err := a.CreateChildRun(ctx, blocked, input); !errors.Is(err, api.ErrConflict) {
			t.Fatal("ignored cluster reservation", err)
		}
		// Synthetic activity never spends live capacity, even with the
		// same drill ID and different owners.
		for _, user := range []string{"drill_one", "drill_two"} {
			owner := api.Scope{TenantID: "drill_limits", UserID: user}
			lane, err := traffic.ForOwner(owner.TenantID, user)
			if err != nil {
				t.Fatal(err)
			}
			shadow, err := traffic.WithContext(ctx, lane)
			if err != nil {
				t.Fatal(err)
			}
			s, run := dispatchParent(t, shadow, a, owner)(harness.Immediate)
			if _, err := b.CreateChildRun(shadow, s, run); err != nil {
				t.Fatal(err)
			}
			if got, err := a.ClaimRun(shadow, user, time.Minute); err != nil || got == nil || got.ID != run.ID {
				t.Fatal("drill claim", got, err)
			}
		}
		claimed, err := b.ClaimRun(ctx, "B", time.Minute)
		if err != nil || claimed == nil || claimed.ID != first.ID {
			t.Fatal("queued work stole an immediate reservation", claimed, err)
		}
		if extra, err := a.ClaimRun(ctx, "A", time.Minute); err != nil || extra != nil {
			t.Fatal("exceeded fleet limit", extra, err)
		}
		if _, err := b.CommitRunStep(ctx, *claimed, RunStep{Status: RunCompleted}); err != nil {
			t.Fatal(err)
		}
		if got, err := a.ClaimRun(ctx, "A", time.Minute); err != nil || got == nil || got.ID != q.ID {
			t.Fatal("queued work remained blocked", got, err)
		}
	}
	t.Run("memory", func(t *testing.T) { db := NewMemory(); check(t, db, db) })
	t.Run("postgres", func(t *testing.T) { a, b := isolatedDispatchPools(t); check(t, a, b) })
}

func TestPostgresDispatchSkipsBusyTenant(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(WithDispatchLimits(t.Context(), 1, 1), 5*time.Second)
	defer cancel()
	for _, tenant := range []string{"busy", "ready"} {
		child, run := dispatchParent(t, ctx, a, api.Scope{TenantID: tenant, UserID: newID()})(harness.Queued)
		if _, err := a.CreateChildRun(ctx, child, run); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	limits, err := childLimits(ctx)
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
	ctx, cancel := context.WithTimeout(WithDispatchCapacity(t.Context(), 2, 4, 3), 10*time.Second)
	defer cancel()
	for _, tenant := range []string{"first", "second"} {
		for range 4 {
			child, run := dispatchParent(t, ctx, a, api.Scope{TenantID: tenant, UserID: newID()})(harness.Queued)
			if _, err := a.CreateChildRun(ctx, child, run); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Each challenger has an independent SQL transaction. A losing SKIP
	// LOCKED claim may return no work, so run another wave after commit.
	const challengers = 8
	type result struct {
		run *Run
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
				r, err := db.ClaimRun(ctx, newID(), time.Minute)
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
