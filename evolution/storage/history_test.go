package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestHistoryRecordedDecisions(t *testing.T) {
	manual, automatic := true, false
	for _, tc := range []struct {
		status, stored, code string
		origin               *bool
	}{
		{wire.RolledBack, manualRollback, "creator_requested_rollback", &manual},
		{wire.RolledBack, "canary deadline elapsed without a promotion decision", "canary_expired", &automatic},
		{wire.RolledBack, "canary feedback rate exceeded policy: missed_context", "feedback_regression", &automatic},
		{wire.RolledBack, "canary business outcome regression: duplicate", "business_regression", &automatic},
		{wire.RolledBack, "promotion evidence could not be verified", "unverified_promotion_evidence", &automatic},
		{wire.RolledBack, "baseline replaced", "baseline_replaced", nil},
		{wire.Promoted, "both cohorts met the clean rollout threshold", "canary_passed", nil},
		{wire.Promoted, "both cohorts met the statistical non-inferiority threshold", "statistical_gate_passed", nil},
		{wire.Rejected, "no candidate passed the arena", "no_candidate_passed", nil},
		{wire.Failed, "architect_failed", "architect_failed", nil},
		{wire.RolledBack, "canary business outcome regression: private", "", nil},
		{wire.RolledBack, "canary feedback rate exceeded policy: private", "", nil},
		{wire.RolledBack, "canary briefing content regression exceeded policy: private", "", nil},
		{wire.Rejected, "", "", nil},
		{wire.PendingApproval, manualRollback, "", nil},
	} {
		c := wire.Campaign{Status: tc.status, History: &wire.CampaignHistory{}}
		projectHistoryReason(&c, tc.stored)
		mark := c.History.ManualRollback
		if c.Reason != tc.code || c.HistoryReason() != tc.code || (mark == nil) != (tc.origin == nil) || mark != nil && *mark != *tc.origin {
			t.Fatalf("wrong history decision for %s / %q", tc.status, tc.stored)
		}
	}
}

func TestPostgresHistoryReportsOnlyBusinessReceipts(t *testing.T) {
	f := readyBusinessCanary(t)
	ctx := api.WithInitiatingParticipant(t.Context(), f.actor)
	repo := store.NewPostgres(f.db)
	// A queued cancellation cannot have an effect. A failed execution with
	// no verdict counts against promotion, but has no posted business result.
	queued := f.admitCandidate(t, "queued", false)
	if _, err := repo.CancelRun(ctx, f.owner, queued.ID); err != nil {
		t.Fatal(err)
	}
	failed := f.admitCandidate(t, "quota", true)
	if _, err := repo.CommitRunStep(ctx, failed, store.RunStep{Status: store.RunFailed, LastError: "quota_exceeded"}); err != nil {
		t.Fatal(err)
	}
	claimed := f.admitCandidate(t, "claimed", true)
	if _, err := repo.CancelRun(ctx, f.owner, claimed.ID); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordBusinessOutcome(ctx, f.owner, claimed.ID, api.BusinessOutcome{Outcome: "duplicate"}); err != nil {
		t.Fatal(err)
	}
	if n, err := f.storage.Watch(ctx); n != 1 || err != nil {
		t.Fatal("expected automatic withdrawal", n, err)
	}
	cs, err := f.storage.ListHistory(t.Context(), f.a.scope, f.a.agent, wire.HistoryQuery{Days: 30})
	if err != nil || len(cs) != 1 || cs[0].Status != wire.RolledBack || cs[0].History == nil {
		t.Fatal("expected history for rolled back release", err)
	}
	h := cs[0].History
	want := wire.BusinessOutcomeCohort{Succeeded: 1, Duplicate: 1, Pending: 1}
	if h.BusinessReceipts == nil || h.BusinessReceipts.Candidate != want || h.ManualRollback == nil || *h.ManualRollback || cs[0].Reason != "business_regression" {
		t.Fatal("wrong receipt accounting or rollback origin", h.BusinessReceipts)
	}
}

func TestPostgresCreatorHistoryWindowAndStableCursor(t *testing.T) {
	db := privateDatabase(t)
	ctx := t.Context()
	s := NewPostgres(db)
	a := seedAgent(t, db)
	// 101 rows have the exact same timestamp. Both failed and withdrawn
	// changes must remain in the denominator, including unscored campaigns.
	_, err := db.Exec(`INSERT INTO evolution_campaigns(
	id,user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy,
	diagnosis_summary,reason,created_at)
	SELECT ('10000000-0000-0000-0000-'||lpad(i::text,12,'0'))::uuid,
	$1,$2,$3,1,'test-'||i,CASE WHEN i=2 THEN 'ROLLED_BACK' ELSE 'FAILED' END,'{}',
	'private evidence','private text',
	transaction_timestamp()-(case when i=102 then 29 when i=103 then 31 else 2 end)*interval '24 hours'
	FROM generate_series(1,103) i`, a.user, a.scope.TenantID, a.agent)
	if err != nil {
		t.Fatal(err)
	}
	query := wire.HistoryQuery{Days: 30}
	first, err := s.ListHistory(ctx, a.scope, a.agent, query)
	if err != nil || len(first) != wire.HistoryPageSize {
		t.Fatalf("first page %d: %v", len(first), err)
	}
	raw, err := json.Marshal(first)
	if err != nil || strings.Contains(string(raw), "private text") || strings.Contains(string(raw), "private evidence") {
		t.Fatal("personal text entered history", err)
	}
	query.Before = first[len(first)-1].ID
	tail, err := s.ListHistory(ctx, a.scope, a.agent, query)
	if err != nil || len(tail) != 2 {
		t.Fatalf("second page %d: %v", len(tail), err)
	}
	for i, c := range append(first, tail...) {
		index := 101 - i
		if i == 101 {
			index = 102
		}
		if !c.ValidHistory() || c.ID != fmt.Sprintf("10000000-0000-0000-0000-%012d", index) || c.History.ManualRollback != nil || len(c.History.Candidates) > 0 {
			t.Fatalf("invalid projection or page order at %d", i)
		}
	}
	for _, o := range []api.Scope{{TenantID: "another", UserID: a.scope.UserID}, {TenantID: a.scope.TenantID, UserID: "not-owner"}} {
		if got, err := s.ListHistory(ctx, o, a.agent, query); !errors.Is(err, wire.ErrNotFound) || len(got) != 0 {
			t.Fatal("foreign history", err)
		}
	}
	for _, q := range []wire.HistoryQuery{{Days: 1}, {Days: 30, Before: "20000000-0000-0000-0000-000000000000"}, {Days: 30, Before: "10000000-0000-0000-0000-000000000103"}} {
		if got, err := s.ListHistory(ctx, a.scope, a.agent, q); err != nil || len(got) != 0 {
			t.Fatalf("out-of-window rows: %d, %v", len(got), err)
		}
	}
}
