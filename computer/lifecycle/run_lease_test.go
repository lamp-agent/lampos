package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
)

func TestScopedRunLeasesAcrossReplicas(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		repo := NewMemory()
		testRunReferences(t, repo, repo)
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := postgresReplicas(t)
		testRunReferences(t, a, b)
	})
}

func TestRunLeaseHeartbeatsAcrossAnHourWithoutGuestCommands(t *testing.T) {
	repo := NewMemory()
	m, _, _, now := testController(t, repo)
	repo.now = func() time.Time { return *now }
	ctx := t.Context()
	if err := m.AcquireSandboxLease(ctx, testOwner, "ses_A", "run_A", 1); err != nil {
		t.Fatal(err)
	}
	if err := m.AcquireSandboxLease(ctx, testOwner, "ses_B", "run_B", 1); err != nil {
		t.Fatal(err)
	}
	if err := m.ReleaseSandboxLease(ctx, testOwner, "ses_A", "run_A", 1); err != nil {
		t.Fatal(err)
	}
	for range 65 {
		*now = now.Add(time.Minute)
		// With the fixture's one-minute warm timeout the owner is already
		// idle by the scheduler clock, and its 90-second run lease is live.
		if err := m.Reap(ctx); err != nil {
			t.Fatal(err)
		}
		if err := m.RenewSandboxLease(ctx, testOwner, "ses_B", "run_B", 1); err != nil {
			t.Fatal(err)
		}
	}
	r, err := m.Get(ctx, testOwner)
	if err != nil || r.Tier != Hot || r.ActiveLeaseCount != 1 {
		t.Fatal(r, err)
	}
	*now = now.Add(wire.SandboxLeaseTTL)
	if err := m.RenewSandboxLease(ctx, testOwner, "ses_B", "run_B", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("revived orphan", err)
	}
	if err := m.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = m.Get(ctx, testOwner)
	if err != nil || r.Tier != Warm || r.ActiveLeaseCount != 0 {
		t.Fatal(r, err)
	}
}

func testRunReferences(t *testing.T, a, b Repository) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	first, _, nodes, _ := testController(t, a)
	second := *first
	second.cfg.Repository = b
	q := wire.SandboxLeaseRequest{SessionID: "session", RunID: "run", Epoch: 1}
	newEpoch := q
	newEpoch.Epoch++
	other := api.Scope{TenantID: "other", UserID: testOwner.UserID}
	use := func(m *Manager, o api.Scope, action string, r wire.SandboxLeaseRequest, want error) {
		t.Helper()
		if err := m.SandboxLease(ctx, o, action, r); !errors.Is(err, want) {
			t.Fatalf("%s %v epoch %d: %v, expected %v", action, o, r.Epoch, err, want)
		}
	}
	// Concurrent first access to a cold owner must not wait for a live
	// reference to finish. Retries of the same epoch own exactly one row.
	results := make(chan error, 2)
	for _, replica := range []*Manager{first, &second} {
		go func() { results <- replica.SandboxLease(ctx, testOwner, wire.LeaseAcquire, q) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	count := func(n int) {
		t.Helper()
		r, err := second.Get(ctx, testOwner)
		if err != nil || r.ActiveLeaseCount != n || r.Tier != Hot || nodes.launches != 1 {
			t.Fatalf("references %d: %+v; launches %d; error %v", n, r, nodes.launches, err)
		}
	}
	count(1)
	use(&second, testOwner, wire.LeaseAcquire, newEpoch, nil)
	count(2)
	use(&second, other, wire.LeaseRenew, q, api.ErrConflict)
	use(&second, other, wire.LeaseRelease, q, nil)
	use(first, testOwner, wire.LeaseRelease, q, nil)
	use(first, testOwner, wire.LeaseRelease, q, nil)
	use(first, testOwner, wire.LeaseRenew, q, api.ErrConflict)
	use(first, testOwner, wire.LeaseRenew, newEpoch, nil)
	count(1)
	if err := first.WithActive(ctx, testOwner, func(context.Context, drivers.Spec) error {
		count(2)
		if err := second.Evict(ctx, testOwner); !errors.Is(err, ErrBusy) {
			t.Fatal(err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	count(1)
	if err := second.Pause(ctx, testOwner); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	// Simulate a crashed holder expiring without a release.
	switch repo := a.(type) {
	case *Memory:
		repo.mu.Lock()
		repo.refs[testOwner][newEpoch.VisitID()] = time.Now().Add(-time.Second)
		repo.mu.Unlock()
	case *Postgres:
		if _, err := repo.db.ExecContext(ctx, `UPDATE computer_sandbox_visits SET expires_at=clock_timestamp() WHERE sandbox_id=$1 AND visit_id=$2`, wire.OwnerKey(testOwner), newEpoch.VisitID()); err != nil {
			t.Fatal(err)
		}
	}
	use(&second, testOwner, wire.LeaseRenew, newEpoch, api.ErrConflict)
	count(0)
	if err := second.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
}
