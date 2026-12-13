package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/scheduler"
)

// Start from a real managed event, a durable decision and its review.
// The creator supplies only synthetic examples in the locked suite.
func admitBusinessBriefingRepair(t *testing.T, f businessFixture, mixed, content bool) wire.Campaign {
	t.Helper()
	ctx, a := t.Context(), f.a
	input := suiteInput()
	input.ExpectedVersion, input.OperationID = 1, "briefing-suite"
	input.Cases[0].EventPayload = `{"kind":"invoice"}`
	if !mixed {
		input.Cases[1].EventPayload = `{"kind":"report"}`
	}
	if _, err := f.storage.PublishAgentSuite(ctx, a.scope, a.agent, input); err != nil {
		t.Fatal(err)
	}
	repo := store.NewPostgres(f.db)
	room, err := repo.Ingress(ctx, store.ExternalMessage{
		Owner: f.owner, AgentID: a.agent, AppID: "business", Topology: "DIRECT", UpsertSession: true,
		ExternalSessionKey: "inbox", ExternalMessageID: "seed", DeliveryMode: store.IngestOnly, Participant: f.actor, Text: "Notifications",
	})
	if err != nil {
		t.Fatal(err)
	}
	caller := pulse.Caller{Owner: f.owner, ActorID: f.actor.ActorID, ActorType: f.actor.ActorType, AnalysisOnly: true}
	control := &scheduler.Store{DB: f.db}
	tr, err := control.Create(ctx, caller, pulse.Spec{SessionID: room.SessionID, AgentID: a.agent,
		Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: "watch", MaxBatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.Ingest(ctx, caller, tr.ID, []byte(`{"external_event_id":"notice","trigger_revision":1,"payload":{"private":true}}`), ""); err != nil {
		t.Fatal(err)
	}
	f.tick()
	r, err := repo.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || r == nil || r.SessionID != room.SessionID {
		t.Fatal("claim briefing", err)
	}
	checkpoint := fmt.Sprintf(`{"agent_version":1,"checkpoint_version":%d}`, api.BriefingCheckpointVersion)
	status := store.RunCompletedSuppressed
	review := api.BriefingReview{Expected: "publish"}
	reason := "false_negative"
	want := wire.RequireBriefingRepair | wire.RequireMissedAlert
	if content {
		status = store.RunCompleted
		review.ContentVerdict = "incorrect"
		reason = "incorrect_briefing"
		want = wire.RequireBriefingRepair | wire.RequireIncorrectBriefing
	}
	step := store.RunStep{Status: status, Checkpoint: json.RawMessage(checkpoint)}
	if content {
		session, err := repo.Get(ctx, f.owner, room.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		id := api.RunEventID(r.ID, r.CheckpointStep+1, 0)
		step.ExpectedHead = session.LastSeq
		step.Events = []harness.SessionEvent{{ID: id, Role: api.Assistant, Modality: api.Text, Text: "Incorrect invoice ID",
			Participant:       &api.Participant{ActorID: a.agent, ActorType: "AGENT", DisplayName: "Invoice"},
			ExternalMessageID: "lamp:event:" + id, BotHopCount: 1,
			Tool: json.RawMessage(`{"lamp_eval_proactive":true,"lamp_untrusted_source":"derived_answer"}`)}}
		step.Stream = []store.RunEvent{{Type: "turn.completed", Data: json.RawMessage(fmt.Sprintf(`{"event_id":%q}`, id))}}
	}
	if _, err := repo.CommitRunStep(ctx, *r, step); err != nil {
		t.Fatal(err)
	}
	as := api.WithInitiatingParticipant(ctx, f.actor)
	if err := repo.ReviewBriefing(as, f.owner, r.ID, review); err != nil {
		t.Fatal(err)
	}
	votes := 1
	if mixed {
		chat := f.submit(f.owner, "chat", "question", 1)
		if err := repo.RecordNegativeFeedbackWithReason(as, f.owner, chat.RunID, api.FeedbackWrongTool); err != nil {
			t.Fatal(err)
		}
		want |= wire.RequireWrongTool
		votes++
	}
	f.tick()
	rows, err := f.storage.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.Queued || rows[0].FeedbackGate != want ||
		rows[0].BusinessFeedbackCount != votes || rows[0].BusinessFeedbackReasons[reason] != 1 {
		t.Fatal("missing reviewed briefing requirements", err)
	}
	return rows[0]
}

func TestBusinessBriefingRepairRecoveryPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, s, a := t.Context(), f.storage, f.a
	c := admitBusinessBriefingRepair(t, f, false, false)
	// Evaluate a rejection, lose the first worker, restore its baseline
	// and measure a candidate that publishes the correct text on all trials.
	pending := completeAgentSuiteForApproval(t, f.db, s, a, c)
	if pending.FeedbackGate != c.FeedbackGate || pending.Winner == 0 {
		t.Fatal("dropped the frozen repair requirement")
	}
	for _, change := range []string{
		`UPDATE evolution_campaigns SET policy=policy-'_briefing_gate' WHERE id=$1`,
		`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}','"training_decisions_v1"') WHERE id=$1`,
	} {
		f.exec(change, c.ID)
		if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
			t.Fatal("downgraded repair proof authorized rollout", err)
		}
	}
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}','"training_repairs_v3"') WHERE id=$1`, c.ID)
	if live, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil || live.Status != wire.CanaryActive {
		t.Fatal("original repair evidence did not authorize rollout", err)
	}
}

func TestBusinessBriefingContentRecoveryPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, s, a := t.Context(), f.storage, f.a
	c := admitBusinessBriefingRepair(t, f, false, true)
	// Both arms publish. The first candidate keeps publishing the wrong
	// text. The replacement must recover that evidence before fixing it.
	pending := completeAgentSuiteForApproval(t, f.db, s, a, c)
	if pending.FeedbackGate != c.FeedbackGate || pending.Winner == 0 {
		t.Fatal("lost content proof during worker replacement")
	}
	for _, version := range []string{"training_decisions_v1", "training_checks_v2", "training_repairs_v3", ""} {
		if version == "" {
			f.exec("UPDATE evolution_campaigns SET policy=policy-'_briefing_gate' WHERE id=$1", c.ID)
		} else {
			f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}',to_jsonb($2::text)) WHERE id=$1`, c.ID, version)
		}
		if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
			t.Fatal("downgraded content proof authorized rollout", version, err)
		}
	}
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}','"training_content_v4"') WHERE id=$1`, c.ID)
	if live, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil || live.Status != wire.CanaryActive {
		t.Fatal("corrected briefing rejected", err)
	}
}

func TestBusinessBriefingRepairGapVersionsPostgres(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    wire.FeedbackGate
	}{
		{"training_decisions_v1", wire.RequireMissedAlert},
		{"training_checks_v2", wire.RequireMissedAlert | wire.RequireWrongTool},
		{"training_repairs_v3", wire.RequireMissedAlert | wire.RequireWrongTool | wire.RequireBriefingRepair},
	} {
		t.Run(tc.version, func(t *testing.T) {
			f := newBusinessFixture(t)
			ctx, s, a := t.Context(), f.storage, f.a
			c := admitBusinessBriefingRepair(t, f, true, false)
			// Restore the same mixed votes under the historically frozen version.
			f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}',to_jsonb($2::text)) WHERE id=$1`, c.ID, tc.version)
			l, err := s.Claim(ctx, "first", time.Minute)
			if err != nil || l == nil || l.Campaign.FeedbackGate != tc.want {
				t.Fatal("wrong proof contract", err)
			}
			f.exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID)
			next, err := s.Claim(ctx, "replacement", time.Minute)
			if err != nil || next == nil || next.Epoch <= l.Epoch || next.Campaign.FeedbackGate != tc.want {
				t.Fatal("takeover changed requirements", err)
			}
			for _, bad := range []wire.FeedbackGate{wire.RequireBriefingRepair, wire.RequireBriefingRepair | wire.RequireMissedAlert} {
				if err := s.RecordFeedbackGap(ctx, *next, bad); !errors.Is(err, api.ErrConflict) {
					t.Fatal("version flag counted as a feedback direction", err)
				}
			}
			if err := s.RecordFeedbackGap(ctx, *next, wire.RequireMissedAlert); err != nil {
				t.Fatal(err)
			}
			rows, err := s.List(ctx, a.scope, a.agent)
			if err != nil || len(rows) != 1 || rows[0].Status != wire.Rejected || rows[0].Reason != "briefing_feedback_not_reproduced" ||
				!strings.Contains(rows[0].Diagnosis, "missed alerts") || strings.Contains(rows[0].Diagnosis, "wrong tool") {
				t.Fatal("unexpected briefing diagnosis", err)
			}
		})
	}
}
