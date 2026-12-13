package storage

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/store"
)

func checkBusinessFeedbackTrial(t *testing.T, f businessFixture, runs int64, base, candidate wire.ConversationFeedbackCohort) {
	t.Helper()
	rows, err := f.storage.List(t.Context(), f.a.scope, f.a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.CanaryActive || rows[0].Trial == nil {
		t.Fatal("missing active feedback trial", err)
	}
	trial := rows[0].Trial
	if !trial.BusinessTraffic || trial.BaselineRuns != runs || trial.CandidateRuns != runs ||
		trial.Feedback == nil || trial.Feedback.Baseline != base || trial.Feedback.Candidate != candidate {
		t.Fatalf("runs %d/%d, feedback %+v, want %d per arm, baseline %+v candidate %+v",
			trial.BaselineRuns, trial.CandidateRuns, trial.Feedback, runs, base, candidate)
	}
	// The pre-experiment vote admitted the campaign. It is not live traffic,
	// and live votes do not rewrite the frozen training input.
	if rows[0].BusinessFeedbackCount != 1 || len(rows[0].BusinessFeedbackReasons) != 0 {
		t.Fatal("canary feedback changed the admission snapshot")
	}
}

// Both arms have one completed run and one negative vote. The unchanged
// aggregate friction rate must not hide a new wrong-tool regression.
func TestBusinessCanaryFeedbackCategoriesCannotCancel(t *testing.T) {
	f := newBusinessFixture(t)
	live, base, candidate := f.promotionReady(t)
	ctx := t.Context()
	repo := store.NewPostgres(f.db)
	voter := api.WithInitiatingParticipant(ctx, f.actor)
	if err := repo.RecordNegativeFeedbackWithReason(voter, f.owner, base.RunID, api.FeedbackSlowResponse); err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordNegativeFeedbackWithReason(voter, f.owner, candidate.RunID, api.FeedbackWrongTool); err != nil {
		t.Fatal(err)
	}
	f.tick()
	checkBusinessFeedbackTrial(t, f, 1, wire.ConversationFeedbackCohort{SlowResponse: 1}, wire.ConversationFeedbackCohort{WrongTool: 1})
	if n, err := f.storage.Watch(ctx); err != nil || n != 1 {
		t.Fatal("expected a decision for the new wrong-tool regression", n, err)
	}
	rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(rows) != 1 || rows[0].ID != live.ID {
		t.Fatal("missing campaign", err)
	}
	if rows[0].Status != wire.RolledBack {
		t.Fatalf("slow responses masked wrong tool calls: got %s, want %s", rows[0].Status, wire.RolledBack)
	}
	if rows[0].Reason != "canary feedback rate exceeded policy: wrong_tool" {
		t.Fatal("rollback did not identify the observed regression")
	}
	if rows[0].Trial != nil {
		t.Fatal("inactive feedback trial still projected")
	}
}

func TestBusinessCanaryFeedbackTrialAndPromotion(t *testing.T) {
	f := newBusinessFixture(t)
	live, base, candidate := f.promotionReady(t)
	ctx := t.Context()
	repo := store.NewPostgres(f.db)
	voter := api.WithInitiatingParticipant(ctx, f.actor)
	var counts wire.ConversationFeedbackCohort
	checkBusinessFeedbackTrial(t, f, 1, counts, counts)
	vote := func(r store.IngressReceipt, reason api.FeedbackReason) {
		t.Helper()
		if err := repo.RecordNegativeFeedbackWithReason(voter, f.owner, r.RunID, reason); err != nil {
			t.Fatal(err)
		}
	}
	// A legacy vote is distinct from no vote. A retry cannot reclassify it.
	vote(base, "")
	vote(candidate, "")
	vote(candidate, "")
	if err := repo.RecordNegativeFeedbackWithReason(voter, f.owner, candidate.RunID, api.FeedbackWrongTool); !errors.Is(err, api.ErrConflict) {
		t.Fatal("legacy vote reclassified", err)
	}
	if n, err := f.storage.Watch(ctx); n != 0 || err != nil {
		t.Fatal("promoted before feedback projection", n, err)
	}
	f.tick()
	counts.Unclassified++
	checkBusinessFeedbackTrial(t, f, 1, counts, counts)

	room := f.room("business")
	for i, tc := range []struct {
		reason api.FeedbackReason
		count  *int64
	}{
		{api.FeedbackIncorrectAnswer, &counts.IncorrectAnswer},
		{api.FeedbackWrongTool, &counts.WrongTool},
		{api.FeedbackIncompleteTask, &counts.IncompleteTask},
		{api.FeedbackMissedContext, &counts.MissedContext},
		{api.FeedbackSlowResponse, &counts.SlowResponse},
	} {
		b := f.submit(f.owner, "old", "base-"+string(tc.reason), live.BaselineVersion)
		c := f.submit(f.owner, room, "candidate-"+string(tc.reason), live.Winner)
		vote(b, tc.reason)
		vote(c, tc.reason)
		vote(c, tc.reason)
		vote(c, "")
		f.tick()
		*tc.count = 1
		checkBusinessFeedbackTrial(t, f, int64(i+2), counts, counts)
	}
	// One more completion per arm. The candidate receives no vote. A
	// denominator of negative votes instead of runs would incorrectly
	// increase its other category rates from 1/7 to 1/6.
	vote(f.submit(f.owner, "old", "base-late", live.BaselineVersion), api.FeedbackSlowResponse)
	f.submit(f.owner, room, "candidate-late", live.Winner)
	f.tick()
	baseline := counts
	baseline.SlowResponse++
	checkBusinessFeedbackTrial(t, f, 7, baseline, counts)
	if n, err := f.storage.Watch(ctx); n != 1 || err != nil {
		t.Fatal("clean category comparison did not finish", n, err)
	}
	rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(rows) != 1 || rows[0].ID != live.ID || rows[0].Status != wire.Promoted || rows[0].Trial != nil {
		t.Fatal("non-regressing candidate not promoted", err)
	}
}
