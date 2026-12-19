package pgstore

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresPlanAtomicRevisionsAndLeaseFence(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	ctx := t.Context()
	owner := api.Scope{TenantID: "plan", UserID: contracts.NewID()}
	_, ss, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	input := contracts.Run{ID: contracts.NewID(), Owner: owner, SessionID: ss.ID, Input: json.RawMessage(`{"text":"work"}`)}
	if _, err = a.CreateRun(ctx, input); err != nil {
		t.Fatal(err)
	}
	claim, err := a.ClaimRun(ctx, "first", time.Minute)
	if err != nil || claim == nil {
		t.Fatal(err)
	}
	first, err := plan.Replace(nil, ss.ID, input.ID, plan.Write{Expected: 0, Goal: "Launch", Items: []plan.WriteItem{{ID: "review", Title: "Review"}, {ID: "publish", Title: "Publish"}}})
	if err != nil {
		t.Fatal(err)
	}
	step := contracts.RunStep{Status: contracts.RunRunning, Plan: first}
	current, err := a.CommitRunStep(ctx, *claim, step)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRunLease(ctx, current); err != nil {
		t.Fatal(err)
	}
	next, err := b.ClaimRun(ctx, "replacement", time.Minute)
	if err != nil || next == nil {
		t.Fatal(err)
	}
	updated, err := plan.Modify(first, plan.Update{Expected: 1, Changes: []plan.Change{{ID: "review", Status: "completed"}}})
	if err != nil {
		t.Fatal(err)
	}
	step.Plan = updated
	if _, err = a.CommitRunStep(ctx, current, step); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatalf("expired writer: %v", err)
	}
	if _, err = b.CommitRunStep(ctx, *next, contracts.RunStep{Status: contracts.RunRunning, Plan: first}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("revision replay: %v", err)
	}
	if _, err = b.CommitRunStep(ctx, *next, step); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := a.db.QueryRowContext(ctx, "SELECT count(*) FROM session_plan_items WHERE session_id=$1 AND run_id=$2", ss.ID, input.ID).Scan(&rows); err != nil || rows != 4 {
		t.Fatalf("versioned items=%d: %v", rows, err)
	}
	evs, err := a.ListRunEvents(ctx, owner, ss.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	revisions := 0
	for _, e := range evs {
		if e.Type == "agent.plan.updated" {
			revisions++
			var l plan.Ledger
			if json.Unmarshal(e.Data, &l) != nil || l.Revision != revisions || l.RunID != input.ID || l.SessionID != ss.ID {
				t.Fatal("misbound plan event")
			}
		}
	}
	if revisions != 2 {
		t.Fatalf("published %d revisions", revisions)
	}
	if _, err = a.ListRunEvents(ctx, api.Scope{TenantID: "other", UserID: owner.UserID}, ss.ID, 0, 100); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("foreign read: %v", err)
	}
}
