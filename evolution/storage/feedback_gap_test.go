package storage

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/internal/evalhost"
)

func TestBusinessFeedbackGapDiagnosis(t *testing.T) {
	for gate, direction := range map[wire.FeedbackGate]string{
		wire.RequireMissedAlert:                             "missed alerts",
		wire.RequireUnwantedAlert:                           "unwanted alerts",
		wire.RequireMissedAlert | wire.RequireUnwantedAlert: "missed and unwanted alerts",
	} {
		reason, summary := feedbackGapDiagnosis(4, gate)
		if reason != "briefing_feedback_not_reproduced" || summary != "Baseline v4 did not reproduce "+direction+" in the training cases. Add distinct synthetic events covering the reviewed behavior and publish a new suite." {
			t.Fatal("changed the briefing-only diagnosis", gate, reason, summary)
		}
	}
	reason, summary := feedbackGapDiagnosis(4, chatFeedbackChecks|wire.RequireMissedAlert|wire.RequireUnwantedAlert)
	if reason != "business_feedback_not_reproduced" {
		t.Fatal("mixed feedback must retain both kinds of advice", reason)
	}
	for _, part := range []string{
		"Baseline v4", "wrong tool calls", "tool fixtures", "arguments", "incorrect final answers", "reference",
		"missed context", "follow-up", "incomplete tasks", "milestone", "structured result",
		"missed alerts", "require a briefing", "unwanted alerts", "stay silent", "Publish a new suite",
	} {
		if !strings.Contains(summary, part) {
			t.Fatal("missing diagnostic guidance", part)
		}
	}
}

func TestBriefingContentFeedbackGapDiagnosis(t *testing.T) {
	for _, extra := range []wire.FeedbackGate{0, wire.RequireUnwantedAlert, wire.RequireIncorrectAnswer} {
		reason, summary := feedbackGapDiagnosis(7, wire.RequireIncorrectBriefing|extra)
		if (reason == "briefing_feedback_not_reproduced") != (extra != wire.RequireIncorrectAnswer) ||
			!strings.Contains(summary, "incorrect briefing content") || !strings.Contains(summary, "should be published") ||
			strings.Contains(summary, "incorrect final answers") != (extra == wire.RequireIncorrectAnswer) ||
			strings.Contains(summary, "unwanted alerts") != (extra == wire.RequireUnwantedAlert) || strings.Contains(summary, "missed alerts") {
			t.Fatal("diagnosis mixed unrelated requirements", reason, summary)
		}
	}
}

func admitFeedbackVotes(t *testing.T, f businessFixture, reasons ...api.FeedbackReason) {
	t.Helper()
	repo := store.NewPostgres(f.db)
	for _, reason := range reasons {
		r := f.submit(f.owner, "private-"+string(reason), "message", 1)
		if err := repo.RecordNegativeFeedbackWithReason(api.WithInitiatingParticipant(t.Context(), f.actor), f.owner, r.RunID, reason); err != nil {
			t.Fatal(err)
		}
	}
	f.tick()
}

func TestBusinessFeedbackGapFencesPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, s, a := t.Context(), f.storage, f.a
	admitFeedbackVotes(t, f, api.FeedbackIncorrectAnswer, api.FeedbackWrongTool)
	l, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil || l == nil || l.Campaign.FeedbackGate != wire.RequireIncorrectAnswer|wire.RequireWrongTool {
		t.Fatal("did not freeze both checks", err)
	}
	for _, missing := range []wire.FeedbackGate{0, 128, wire.RequireMissedAlert, wire.RequireWrongTool | wire.RequireIncompleteTask} {
		if err := s.RecordFeedbackGap(ctx, *l, missing); !errors.Is(err, api.ErrConflict) {
			t.Fatal("invented a gap outside the frozen checks", missing, err)
		}
	}
	forged := *l
	forged.Campaign.FeedbackGate = wire.RequireWrongTool
	if err := s.RecordFeedbackGap(ctx, forged, wire.RequireWrongTool); !errors.Is(err, api.ErrConflict) {
		t.Fatal("lease dropped a required check", err)
	}
	forged.Campaign.TrainingPartition = arena.ConversationPartition
	if _, err := s.SaveProposals(ctx, forged, "check labels", []wire.Proposal{appendGuidance(t, l, "Check formatting."), appendGuidance(t, l, "Check inputs.")}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("committed unchecked proposals", err)
	}
	forged = *l
	forged.Campaign.BusinessFeedbackReasons = maps.Clone(l.Campaign.BusinessFeedbackReasons)
	forged.Campaign.BusinessFeedbackReasons["wrong_tool"]++
	forged.Campaign.BusinessFeedbackCount++
	if err := s.RecordFeedbackGap(ctx, forged, wire.RequireWrongTool); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed counts without changing the mask", err)
	}
	f.exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", l.Campaign.ID)
	next, err := s.Claim(ctx, l.Worker, time.Minute)
	if err != nil || next == nil || next.Epoch <= l.Epoch {
		t.Fatal("replacement claim", err)
	}
	if err := s.RecordFeedbackGap(ctx, *l, wire.RequireIncorrectAnswer); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale worker retired the campaign", err)
	}
	if err := s.RecordFeedbackGap(ctx, *next, wire.RequireWrongTool); err != nil {
		t.Fatal(err)
	}
	if err := s.Renew(ctx, *next, time.Minute); !errors.Is(err, api.ErrConflict) {
		t.Fatal("diagnosed campaign still leased", err)
	}
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.Rejected || rows[0].Reason != "business_feedback_not_reproduced" ||
		!strings.Contains(rows[0].Diagnosis, "wrong tool calls") || strings.Contains(rows[0].Diagnosis, "incorrect final answers") || len(rows[0].Candidates) != 0 {
		t.Fatal("diagnosis should include only missing dimensions", err)
	}
}

// A failing final answer does not establish a wrong tool call or prove
// context was lost. No synthesis or promotion should be attempted.
func TestBusinessFeedbackGapBeforeSynthesisPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, db, s, a := t.Context(), f.db, f.storage, f.a
	admitFeedbackVotes(t, f, api.FeedbackWrongTool, api.FeedbackMissedContext)
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("vote", &suiteReplay{})
	driver := env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy)
	worker := pipeline.Worker{ID: "diagnose", Store: s, Miner: noDiagnosticTraining{t}, Mutator: noDiagnosticTraining{t}, Arena: arena.New(driver)}
	if claimed, err := worker.RunOnce(ctx); !claimed || err != nil {
		t.Fatal("diagnosing the training suite", err)
	}
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.Rejected || rows[0].Reason != "business_feedback_not_reproduced" ||
		len(rows[0].Candidates) != 0 || rows[0].Winner != 0 || !strings.Contains(rows[0].Diagnosis, "tool fixtures") || !strings.Contains(rows[0].Diagnosis, "follow-up") {
		t.Fatal("training evidence gap was not diagnosed", err)
	}
	for _, private := range []string{"private-", "Confidential customer data", "Document label", "invoice", "report", "verified"} {
		if strings.Contains(rows[0].Diagnosis, private) {
			t.Fatal("diagnosis disclosed private data")
		}
	}
}
