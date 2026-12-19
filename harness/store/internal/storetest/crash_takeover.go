package storetest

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
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func NewCrashTestRun(t *testing.T, ctx context.Context, repo RunRepository) contracts.Run {
	t.Helper()
	owner := api.Scope{TenantID: "crash-recovery", UserID: contracts.NewID()}
	dot, _, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, contracts.NewID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	r, err := repo.CreateRun(ctx, contracts.Run{Owner: owner, SessionID: task.ID, Input: json.RawMessage(`{"text":"fixture-private-input"}`)})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func RequireCrashTestClaim(t *testing.T, ctx context.Context, repo contracts.RunStore, id string, count int) contracts.Run {
	t.Helper()
	r, err := repo.ClaimRun(ctx, "worker-"+contracts.NewID(), time.Minute)
	if err != nil || r == nil || r.ID != id || r.Status != contracts.RunRunning || r.CrashTakeoverCount != count {
		t.Fatalf("claim for %s with takeover count %d: %+v, %v", id, count, r, err)
	}
	return *r
}

func ExerciseCrashTakeoverBreaker(t *testing.T, a, b RunRepository, expire func(string)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r := NewCrashTestRun(t, ctx, a)
	if _, err := b.ClaimRun(contracts.WithMaxCrashTakeovers(ctx, -1), "invalid-budget", time.Minute); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("negative takeover budget: %v", err)
	}
	first := RequireCrashTestClaim(t, ctx, a, r.ID, 0)
	if err := a.ReleaseRunLease(ctx, first); err != nil {
		t.Fatal(err)
	}
	released := RequireCrashTestClaim(t, ctx, b, r.ID, 0)
	// A worker can hand off its checkpoint at a clean step boundary.
	step, err := b.CommitRunStep(ctx, released, contracts.RunStep{Status: contracts.RunRunning, Checkpoint: json.RawMessage(`{"receipt":"fixture-private-tool-result"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseRunLease(ctx, step); err != nil {
		t.Fatal(err)
	}
	resumed := RequireCrashTestClaim(t, ctx, a, r.ID, 0)
	expire(r.ID)

	// Both pools contend for the same expired lease. Check the count on the
	// winner as well as on the stored row after all other claims have returned.
	type result struct {
		run *contracts.Run
		err error
	}
	const peers = 20
	start := make(chan struct{})
	results := make(chan result, peers)
	for i := range peers {
		repo := []RunRepository{a, b}[i%2]
		go func() {
			<-start
			claim, err := repo.ClaimRun(ctx, fmt.Sprintf("peer-%d", i), time.Minute)
			results <- result{claim, err}
		}()
	}
	close(start)
	var winner *contracts.Run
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
		next := RequireCrashTestClaim(t, ctx, b, r.ID, count)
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
	if err != nil || q.Status != contracts.RunQuarantined || q.CrashTakeoverCount != 4 || q.LeaseOwner != "" || !q.LeaseExpiresAt.IsZero() || q.CheckpointStep != resumed.CheckpointStep {
		t.Fatalf("quarantine: %+v, %v", q, err)
	}
	if len(q.Input) != 0 || len(q.Checkpoint) != 0 || len(q.Overrides) != 0 {
		t.Fatal("status read fetched the quarantined execution payload")
	}
	if canceled, err := b.CancelRun(ctx, r.Owner, r.ID); err != nil || canceled.Status != contracts.RunQuarantined {
		t.Fatalf("cancel replaced terminal quarantine: %+v, %v", canceled, err)
	}
	if err := b.CheckRunLease(ctx, last); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatalf("old lease after quarantine: %v", err)
	}
	if _, err := a.CommitRunStep(ctx, last, contracts.RunStep{Status: contracts.RunCompleted}); !errors.Is(err, contracts.ErrStaleLeaseFence) {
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
			Count  int                 `json:"crash_takeover_count"`
			Epoch  uint64              `json:"lease_epoch"`
			Status contracts.RunStatus `json:"status"`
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
		case e.Type == "run.status" && meta.Status == contracts.RunQuarantined:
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
	next, err := a.CreateRun(ctx, contracts.Run{Owner: r.Owner, SessionID: r.SessionID, Input: r.Input})
	if err != nil {
		t.Fatal(err)
	}
	override := contracts.WithMaxCrashTakeovers(ctx, 0)
	RequireCrashTestClaim(t, override, b, next.ID, 0)
	expire(next.ID)
	if claim, err := a.ClaimRun(override, "no-retries", time.Minute); err != nil || claim != nil {
		t.Fatalf("zero recovery budget: %+v, %v", claim, err)
	}
	next, err = b.GetRun(ctx, next.Owner, next.ID)
	if err != nil || next.Status != contracts.RunQuarantined || next.CrashTakeoverCount != 1 {
		t.Fatalf("zero-budget terminal state: %+v, %v", next, err)
	}
	if err := b.ArchiveTask(ctx, r.Owner, r.SessionID); err != nil {
		t.Fatalf("quarantine kept task active: %v", err)
	}
}
