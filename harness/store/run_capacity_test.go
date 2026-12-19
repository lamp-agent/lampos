package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestMemoryDurableChildCapacity(t *testing.T) {
	db := NewMemory()
	exerciseChildCapacity(t, db, db)
}

func TestPostgresDurableChildCapacity(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseChildCapacity(t, a, b)
}

func exerciseChildCapacity(t *testing.T, a, b runRepository) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = WithDispatchLimits(ctx, 1, 2)
	// Separate owners share the tenant budget independently of per-parent FIFO.
	newChild := func(mode harness.DispatchMode) (harness.Session, Run) {
		t.Helper()
		return storetest.DispatchParent(t, ctx, a, api.Scope{TenantID: "capacity", UserID: newID()})(mode)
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

func TestDispatchClusterLimitAndDrillPools(t *testing.T) {
	check := func(t *testing.T, a, b runRepository) {
		ctx := WithDispatchCapacity(t.Context(), 3, 3, 1)
		newChild := storetest.DispatchParent(t, ctx, a, api.Scope{TenantID: "old", UserID: newID()})
		queued, q := newChild(harness.Queued)
		if _, err := a.CreateChildRun(ctx, queued, q); err != nil {
			t.Fatal(err)
		}
		immediate, first := storetest.DispatchParent(t, ctx, b, api.Scope{TenantID: "new", UserID: newID()})(harness.Immediate)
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
			s, run := storetest.DispatchParent(t, shadow, a, owner)(harness.Immediate)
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
