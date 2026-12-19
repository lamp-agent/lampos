package pgstore

import (
	"context"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func expireCrashTestLease(t *testing.T, db *Postgres, id string) {
	t.Helper()
	// Keep fault injection deterministic across a VM clock correction.
	// Check the row count so a missing lease cannot masquerade as expiry.
	res, err := db.db.ExecContext(t.Context(), "UPDATE agent_runs SET lease_expires_at=to_timestamp(0) WHERE id=$1 AND status='RUNNING'", id)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("expected one running lease to expire, got %d: %v", n, err)
	}
}

func TestPostgresCrashTakeoverBreaker(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	storetest.ExerciseCrashTakeoverBreaker(t, a, b, func(id string) { expireCrashTestLease(t, a, id) })
}

func TestPostgresCrashTakeoverSkipsLockedOrphan(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first := storetest.NewCrashTestRun(t, ctx, a)
	second := storetest.NewCrashTestRun(t, ctx, b)
	storetest.RequireCrashTestClaim(t, ctx, a, first.ID, 0)
	storetest.RequireCrashTestClaim(t, ctx, b, second.ID, 0)
	expireCrashTestLease(t, a, first.ID)
	expireCrashTestLease(t, a, second.ID)
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var id string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM agent_runs WHERE id=$1 FOR UPDATE", first.ID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	withoutWaiting, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	storetest.RequireCrashTestClaim(t, withoutWaiting, b, second.ID, 1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	storetest.RequireCrashTestClaim(t, ctx, b, first.ID, 1)
}
