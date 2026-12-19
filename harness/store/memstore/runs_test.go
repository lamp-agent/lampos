package memstore

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func expireLease(m *Memory) func(string) {
	return func(id string) {
		m.mu.Lock()
		defer m.mu.Unlock()
		row := m.runs[id]
		row.LeaseExpiresAt = time.Now().Add(-time.Second)
		m.runs[id] = row
	}
}

func TestMemoryRunRecovery(t *testing.T) {
	m := NewMemory()
	storetest.ExerciseRunRecovery(t, m, m, expireLease(m))
}

func TestMemoryCrashTakeoverBreaker(t *testing.T) {
	m := NewMemory()
	storetest.ExerciseCrashTakeoverBreaker(t, m, m, expireLease(m))
}

func TestTenantDispatchAcrossReplicas(t *testing.T) {
	m := NewMemory()
	storetest.ExerciseTenantDispatch(t, m, m, expireLease(m))
}

func TestMemoryRunTaintTakeover(t *testing.T) {
	m := NewMemory()
	storetest.ExerciseTaintTakeover(t, m, m, expireLease(m))
}

func TestMemoryInnerJournal(t *testing.T) {
	db := NewMemory()
	storetest.ExerciseInnerJournal(t, db, db, expireLease(db), func(ctx context.Context, run contracts.Run, c contracts.InnerCall, fp string) error {
		db.mu.Lock()
		defer db.mu.Unlock()
		return db.rearmInnerCallLocked(run.ID, c.ModelStep, c.OuterCallID, c.Index, fp)
	})
}

func TestMemoryLeaseUsesElapsedTimeForClaimAndRenewal(t *testing.T) {
	ctx := t.Context()
	m := NewMemory()
	owner := api.Scope{TenantID: "lease-clock", UserID: contracts.NewID()}
	_, session, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	row, err := m.CreateRun(ctx, contracts.Run{ID: contracts.NewID(), Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := m.ClaimRun(ctx, "worker", 15*time.Second)
	if err != nil || claim == nil {
		t.Fatal(claim, err)
	}
	check := func() {
		t.Helper()
		deadline := m.runs[row.ID].LeaseExpiresAt
		// Round(0) only strips the monotonic reading. Having one on each
		// side of Before/After makes a host wall-clock jump immaterial.
		if deadline == deadline.Round(0) {
			t.Fatal("internal lease deadline lost its monotonic reading")
		}
		out, err := m.GetRun(ctx, owner, row.ID)
		if err != nil || out.LeaseExpiresAt.Location() != time.UTC || !out.LeaseExpiresAt.Equal(deadline) {
			t.Fatal("public UTC deadline does not match the lease", err)
		}
		if err := m.CheckRunLease(ctx, out); err != nil {
			t.Fatal("a serialized claim should use the store's deadline", err)
		}
	}
	check()
	if err = m.RenewRunLease(ctx, *claim, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	check()
}
