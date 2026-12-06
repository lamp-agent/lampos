package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func newCrashTestRun(t *testing.T, ctx context.Context, repo runRepository) Run {
	t.Helper()
	owner := api.Scope{TenantID: "crash-recovery", UserID: newID()}
	dot, _, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	r, err := repo.CreateRun(ctx, Run{Owner: owner, SessionID: task.ID, Input: json.RawMessage(`{"text":"fixture-private-input"}`)})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func requireCrashTestClaim(t *testing.T, ctx context.Context, repo RunStore, id string, count int) Run {
	t.Helper()
	r, err := repo.ClaimRun(ctx, "worker-"+newID(), time.Minute)
	if err != nil || r == nil || r.ID != id || r.Status != RunRunning || r.CrashTakeoverCount != count {
		t.Fatalf("claim for %s with takeover count %d: %+v, %v", id, count, r, err)
	}
	return *r
}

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

func TestMemoryCrashTakeoverBreaker(t *testing.T) {
	db := NewMemory()
	exerciseCrashTakeoverBreaker(t, db, db, func(id string) {
		db.mu.Lock()
		defer db.mu.Unlock()
		r := db.runs[id]
		r.LeaseExpiresAt = time.Now().Add(-time.Second)
		db.runs[id] = r
	})
}

func TestPostgresCrashTakeoverBreaker(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseCrashTakeoverBreaker(t, a, b, func(id string) { expireCrashTestLease(t, a, id) })
}

func exerciseCrashTakeoverBreaker(t *testing.T, a, b runRepository, expire func(string)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := newCrashTestRun(t, ctx, a)
	if _, err := b.ClaimRun(WithMaxCrashTakeovers(ctx, -1), "invalid-budget", time.Minute); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("negative takeover budget: %v", err)
	}
	first := requireCrashTestClaim(t, ctx, a, r.ID, 0)
	if err := a.ReleaseRunLease(ctx, first); err != nil {
		t.Fatal(err)
	}
	released := requireCrashTestClaim(t, ctx, b, r.ID, 0)
	// A worker can hand off its checkpoint at a clean step boundary.
	step, err := b.CommitRunStep(ctx, released, RunStep{Status: RunRunning, Checkpoint: json.RawMessage(`{"receipt":"fixture-private-tool-result"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseRunLease(ctx, step); err != nil {
		t.Fatal(err)
	}
	resumed := requireCrashTestClaim(t, ctx, a, r.ID, 0)
	expire(r.ID)

	// Both pools contend for the same expired lease. Check the count on the
	// winner as well as on the stored row after all other claims have returned.
	type result struct {
		run *Run
		err error
	}
	const peers = 20
	start := make(chan struct{})
	results := make(chan result, peers)
	for i := range peers {
		repo := []runRepository{a, b}[i%2]
		go func() {
			<-start
			claim, err := repo.ClaimRun(ctx, fmt.Sprintf("peer-%d", i), time.Minute)
			results <- result{claim, err}
		}()
	}
	close(start)
	var winner *Run
	var claimErr error
	winners := 0
	for range peers {
		got := <-results
		if got.err != nil {
			claimErr = got.err
		}
		if got.run != nil {
			winner = got.run
			winners++
		}
	}
	if claimErr != nil || winners != 1 || winner.ID != r.ID || winner.LeaseEpoch != resumed.LeaseEpoch+1 || winner.CrashTakeoverCount != 1 {
		t.Fatalf("competing reapers: %d winners, last claim %+v, %v", winners, winner, claimErr)
	}
	stored, err := b.GetRun(ctx, r.Owner, r.ID)
	if err != nil || stored.LeaseEpoch != winner.LeaseEpoch || stored.CrashTakeoverCount != 1 {
		t.Fatalf("takeover was not recorded exactly once: %+v, %v", stored, err)
	}
	last := *winner
	for count := 2; count <= 3; count++ {
		expire(r.ID)
		next := requireCrashTestClaim(t, ctx, b, r.ID, count)
		if next.LeaseEpoch != last.LeaseEpoch+1 {
			t.Fatalf("epoch advanced from %d to %d", last.LeaseEpoch, next.LeaseEpoch)
		}
		last = next
	}
	expire(r.ID)
	if claim, err := a.ClaimRun(ctx, "fourth-reaper", time.Minute); err != nil || claim != nil {
		t.Fatalf("fourth expired lease was handed to the executor: %+v, %v", claim, err)
	}
	q, err := b.GetRun(ctx, r.Owner, r.ID)
	if err != nil || q.Status != RunQuarantined || q.CrashTakeoverCount != 4 || q.LeaseOwner != "" || !q.LeaseExpiresAt.IsZero() || q.CheckpointStep != resumed.CheckpointStep {
		t.Fatalf("quarantine: %+v, %v", q, err)
	}
	if len(q.Input) != 0 || len(q.Checkpoint) != 0 || len(q.Overrides) != 0 {
		t.Fatal("status read fetched the quarantined execution payload")
	}
	if canceled, err := b.CancelRun(ctx, r.Owner, r.ID); err != nil || canceled.Status != RunQuarantined {
		t.Fatalf("cancel replaced terminal quarantine: %+v, %v", canceled, err)
	}
	if err := b.CheckRunLease(ctx, last); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("old lease after quarantine: %v", err)
	}
	if _, err := a.CommitRunStep(ctx, last, RunStep{Status: RunCompleted}); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("obsolete step commit: %v", err)
	}
	events, err := b.ListRunEvents(ctx, r.Owner, r.SessionID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	resumes, quarantines, terminalStatuses := 0, 0, 0
	for _, e := range events {
		if e.Type != "run.resuming" && e.Type != "run.quarantined" && e.Type != "run.status" {
			continue
		}
		if bytes.Contains(e.Data, []byte("fixture-private-")) {
			t.Fatalf("%s exposed private execution data", e.Type)
		}
		var meta struct {
			Count  int       `json:"crash_takeover_count"`
			Epoch  uint64    `json:"lease_epoch"`
			Status RunStatus `json:"status"`
		}
		if err := json.Unmarshal(e.Data, &meta); err != nil {
			t.Fatal(err)
		}
		switch {
		case e.Type == "run.resuming" && meta.Count > 0:
			resumes++
			if meta.Count != resumes || meta.Epoch != resumed.LeaseEpoch+uint64(resumes) {
				t.Fatalf("recovery event: %+v", e)
			}
		case e.Type == "run.quarantined":
			quarantines++
			if meta.Count != 4 || meta.Epoch != q.LeaseEpoch {
				t.Fatalf("quarantine event: %+v", e)
			}
		case e.Type == "run.status" && meta.Status == RunQuarantined:
			terminalStatuses++
			if meta.Epoch != q.LeaseEpoch || meta.Count != 4 {
				t.Fatalf("terminal status event: %+v", e)
			}
		}
	}
	if resumes != 3 || quarantines != 1 || terminalStatuses != 1 {
		t.Fatalf("recovery journal had %d resumes, %d quarantine notices and %d terminal statuses", resumes, quarantines, terminalStatuses)
	}

	// A new run in the same session must pass its quarantined FIFO predecessor.
	// Override the default to zero to verify that the first expiry now isolates it.
	next, err := a.CreateRun(ctx, Run{Owner: r.Owner, SessionID: r.SessionID, Input: r.Input})
	if err != nil {
		t.Fatal(err)
	}
	override := WithMaxCrashTakeovers(ctx, 0)
	requireCrashTestClaim(t, override, b, next.ID, 0)
	expire(next.ID)
	if claim, err := a.ClaimRun(override, "no-retries", time.Minute); err != nil || claim != nil {
		t.Fatalf("zero recovery budget: %+v, %v", claim, err)
	}
	next, err = b.GetRun(ctx, next.Owner, next.ID)
	if err != nil || next.Status != RunQuarantined || next.CrashTakeoverCount != 1 {
		t.Fatalf("zero-budget terminal state: %+v, %v", next, err)
	}
	if err := b.ArchiveTask(ctx, r.Owner, r.SessionID); err != nil {
		t.Fatalf("quarantine kept task active: %v", err)
	}
}

func TestPostgresCrashTakeoverSkipsLockedOrphan(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first := newCrashTestRun(t, ctx, a)
	second := newCrashTestRun(t, ctx, b)
	requireCrashTestClaim(t, ctx, a, first.ID, 0)
	requireCrashTestClaim(t, ctx, b, second.ID, 0)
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
	requireCrashTestClaim(t, withoutWaiting, b, second.ID, 1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	requireCrashTestClaim(t, ctx, b, first.ID, 1)
}
