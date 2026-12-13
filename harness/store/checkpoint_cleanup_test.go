package store

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRunCheckpointClaimCompatibility(t *testing.T) {
	check := func(t *testing.T, a, b runRepository) {
		t.Helper()
		ctx := t.Context()
		future := newCrashTestRun(t, ctx, a)
		claim := requireCrashTestClaim(t, ctx, a, future.ID, 0)
		saved, err := a.CommitRunStep(ctx, claim, RunStep{Status: RunRunning, Checkpoint: json.RawMessage(
			`{"checkpoint_version":2,"phase":"STEP_COMMITTED","future":true,"opaque_reasoning":[{"data":"opaque"}]}`)})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.ReleaseRunLease(ctx, saved); err != nil {
			t.Fatal(err)
		}
		eligible := newCrashTestRun(t, ctx, b)
		other := requireCrashTestClaim(t, ctx, b, eligible.ID, 0)
		if run, err := b.ClaimRun(ctx, "older-replica", time.Minute); err != nil || run != nil {
			t.Fatal("unreadable work was acquired", err)
		}
		current, err := b.GetRun(ctx, future.Owner, future.ID)
		if err != nil || current.Status != RunQueued || current.LeaseEpoch != saved.LeaseEpoch || current.CrashTakeoverCount != 0 {
			t.Fatal("an incompatible reader changed the future lease", err)
		}
		canceled, err := b.CancelRun(ctx, future.Owner, future.ID)
		if err != nil {
			t.Fatal(err)
		}
		completed, err := b.CommitRunStep(ctx, other, RunStep{Status: RunCompleted, Checkpoint: json.RawMessage(
			`{"checkpoint_version":1,"phase":"STEP_COMMITTED","future":true,"opaque_reasoning":[{"data":"opaque"}]}`)})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range []Run{canceled, completed} {
			saved, err := a.GetRun(ctx, r.Owner, r.ID)
			var fields map[string]json.RawMessage
			if err != nil || json.Unmarshal(saved.Checkpoint, &fields) != nil || fields["opaque_reasoning"] != nil || string(fields["future"]) != "true" {
				t.Fatalf("incorrect terminal cleanup for %s: %v", r.Status, err)
			}
		}
	}
	t.Run("memory", func(t *testing.T) { repo := NewMemory(); check(t, repo, repo) })
	t.Run("postgres", func(t *testing.T) { a, b := isolatedDispatchPools(t); check(t, a, b) })
}
