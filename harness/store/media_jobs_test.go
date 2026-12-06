package store

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type mediaJobsFixture interface {
	runRepository
	MediaJobStore
}

func TestMediaJobAtomicParkingFencingAndWake(t *testing.T) {
	t.Run("memory", func(t *testing.T) { db := NewMemory(); checkMediaFences(t, db, db) })
	t.Run("postgres", func(t *testing.T) { a, b := isolatedDispatchPools(t); checkMediaFences(t, a, b) })
}
func checkMediaFences(t *testing.T, a, b mediaJobsFixture) {
	t.Helper()
	ctx := t.Context()
	park := func() Run {
		created := newCrashTestRun(t, ctx, a)
		r := requireCrashTestClaim(t, ctx, a, created.ID, 0)
		j := MediaJob{Operation: api.ToolIdempotencyKey(r.ID, 1, "call"), RunID: r.ID, Owner: r.Owner, SessionID: r.SessionID, StepNo: 1, AgentID: "dot-default", AgentVersion: 1, ToolCallID: "call", Route: "video-route", ProviderJobID: "upstream-receipt"}
		waiting, err := a.CommitRunStep(ctx, r, RunStep{PendingMediaJob: &j, Status: RunWaitingRemoteJob, PendingRemoteJobID: j.Operation, Checkpoint: json.RawMessage(`{"state":"frozen"}`)})
		if err != nil {
			t.Fatal(err)
		}
		if waiting.Status != RunWaitingRemoteJob || !waiting.WakeAt.IsZero() || waiting.LeaseOwner != "" {
			t.Fatalf("not parked: %+v", waiting)
		}
		if r, err := a.ClaimRun(ctx, "should-be-free", time.Minute); err != nil || r != nil {
			t.Fatalf("worker reclaimed parked media: %v %v", r, err)
		}
		return waiting
	}
	wait := park()
	// This batch tests exclusion during a live lease. The next phase expires
	// the lease explicitly, independent of scheduling or database load.
	batch, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	var wg sync.WaitGroup
	start := make(chan struct{})
	success := make(chan MediaJob, 8)
	fail := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p := a
			if i%2 != 0 {
				p = b
			}
			j, err := p.ClaimMediaJob(batch, time.Minute)
			if err != nil {
				fail <- err
			}
			if j != nil {
				success <- *j
			}
		}()
	}
	close(start)
	wg.Wait()
	close(fail)
	for err := range fail {
		t.Fatal(err)
	}
	if len(success) != 1 {
		close(success)
		t.Errorf("%d pollers won for parked run %s", len(success), wait.ID)
		for claim := range success {
			t.Logf("claimed run %s at attempt %d", claim.RunID, claim.Attempts)
		}
		t.FailNow()
	}
	stale := <-success
	if stale.RunID != wait.ID || stale.Attempts != 1 || stale.PollToken == "" {
		t.Fatalf("unexpected initial claim: run=%s attempts=%d", stale.RunID, stale.Attempts)
	}
	if err := b.CheckMediaClaim(ctx, stale); err != nil {
		t.Fatal("initial claim lost its fence before expiry", err)
	}
	// Simulate death after the provider replied but before publishing the receipt.
	switch db := a.(type) {
	case *Memory:
		db.mu.Lock()
		db.mediaJobs[stale.Operation].until = time.Now().Add(-time.Minute)
		db.mu.Unlock()
	case *Postgres:
		res, err := db.db.ExecContext(ctx, `UPDATE pending_media_jobs SET poll_until='-infinity',next_poll_at='-infinity' WHERE operation_key=$1 AND poll_token=$2`, stale.Operation, stale.PollToken)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("expired %d media leases: %v", n, err)
		}
	}
	live, err := b.ClaimMediaJob(ctx, time.Minute)
	if err != nil || live == nil || live.Operation != stale.Operation || live.Attempts != 2 || live.PollToken == "" || live.PollToken == stale.PollToken {
		t.Fatalf("takeover %v %v", live, err)
	}
	result := json.RawMessage(`{"artifact_id":"video-result"}`)
	if err = a.SettleMediaJob(ctx, stale, result, 0); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("stale claimant finalized: %v", err)
	}
	if err = b.SettleMediaJob(ctx, *live, result, 0); err != nil {
		t.Fatal(err)
	}
	resumed := requireCrashTestClaim(t, ctx, b, wait.ID, 0)
	got, err := a.MediaResult(ctx, resumed, stale.Operation)
	var receipt map[string]string
	if err != nil || json.Unmarshal(got, &receipt) != nil || receipt["artifact_id"] != "video-result" {
		t.Fatalf("missing saved result: %s %v", got, err)
	}
	if _, err = a.CommitRunStep(ctx, resumed, RunStep{Status: RunCompleted}); err != nil {
		t.Fatal(err)
	}
	canceled := park()
	poll, err := a.ClaimMediaJob(ctx, time.Minute)
	if err != nil || poll == nil {
		t.Fatal("no poll claim", err)
	}
	if _, err = b.CancelRun(ctx, canceled.Owner, canceled.ID); err != nil {
		t.Fatal(err)
	}
	if err = a.CheckMediaClaim(ctx, *poll); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("canceled run can still poll: %v", err)
	}
	if err = a.SettleMediaJob(ctx, *poll, result, 0); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("completion resurrected canceled run: %v", err)
	}
	canceled, err = b.GetRun(ctx, canceled.Owner, canceled.ID)
	if err != nil || canceled.Status != RunCanceled {
		t.Fatalf("status %s %v", canceled.Status, err)
	}
}
