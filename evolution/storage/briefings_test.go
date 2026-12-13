package storage

import (
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Isolate the enrollment and watchdog SQL from the offline evaluator, using
// the same live app rooms and initial user turns as the ordinary canary test.
// The public scenario runs the full Arena and real event scheduler.
func TestBusinessBriefingCanaryEnrollment(t *testing.T) {
	for _, kind := range []string{"events", "mixed"} {
		t.Run(kind, func(t *testing.T) {
			ctx, f := t.Context(), newBusinessFixture(t)
			cases := []wire.AgentSuiteCase{
				{ID: "low", Prompt: "Report urgent changes", EventPayload: `{"level":1}`, ExpectSuppressed: true},
				{ID: "high", Prompt: "Report urgent changes", EventPayload: `{"level":5}`, Answer: "Elevated"},
			}
			if kind == "mixed" {
				cases[1] = wire.AgentSuiteCase{ID: "chat", Prompt: "Report current level", Answer: "Normal"}
			}
			if _, err := f.storage.PublishAgentSuite(ctx, f.a.scope, f.a.agent, wire.AgentSuiteInput{OperationID: "alerts", ExpectedVersion: 1, Cases: cases}); err != nil {
				t.Fatal("publish event suite", err)
			}
			f.submit(f.owner, "old", "before", 1)
			c := pendingCohortFixture(t, f.db, f.storage, f.a, 2, "briefing")
			f.exec("UPDATE agent_versions SET lifecycle_state='CANARY' WHERE agent_id=$1 AND version=2", f.a.agent)
			f.exec("UPDATE evolution_campaigns SET status='CANARY_ACTIVE',canary_started_at=now() WHERE id=$1", c.ID)
			base := f.submit(f.owner, "old", "base", 1)
			winner := f.submit(f.owner, f.room("business"), "winner", 2)
			check := func(b, w wire.BriefingCohort) {
				t.Helper()
				rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
				if err != nil || len(rows) != 1 || rows[0].Status != wire.CanaryActive || rows[0].Trial == nil {
					t.Fatal("missing trial", err)
				}
				trial := rows[0].Trial
				if trial.BaselineRuns != 1 || trial.CandidateRuns != 1 || trial.Briefings == nil {
					t.Fatal("event population crossed into chat or was omitted")
				}
				want := wire.BriefingTrial{RequiresPublish: kind == "events", RequiresSuppress: true, Baseline: b, Candidate: w}
				if *trial.Briefings != want {
					t.Fatalf("event cohorts got %+v want %+v", *trial.Briefings, want)
				}
			}
			hold := func() {
				t.Helper()
				if n, err := f.storage.Watch(ctx); err != nil || n != 0 {
					t.Fatal("premature decision", n, err)
				}
			}
			if kind == "mixed" {
				f.tick()
				check(wire.BriefingCohort{}, wire.BriefingCohort{})
				hold() // The two user turns alone must not approve an event change.
			}
			add := func(sid, status, actual, expected string, execution int) {
				t.Helper()
				f.exec(`WITH added AS (
					INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,origin,run_kind,status,input,checkpoint,agent_version)
					SELECT gen_random_uuid(),d.user_id,convert_to('app.'||s.app_id,'UTF8'),s.dot_id,s.id,'immediate','PROACTIVE_EVENT_BATCH','TURN',$2,
					 '{"analysis_only":true,"participant":{"actor_type":"HUMAN","actor_id":"buyer"},"events":[{}]}',
					 jsonb_strip_nulls(jsonb_build_object('agent_version',nullif($5::int,0),'checkpoint_version',2)),$5::int
					FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=$1
					RETURNING id,session_id)
					INSERT INTO evolution_briefing_reviews(run_id,business_app_id,agent_version,campaign_id,actual_decision,expected_decision,reviewed_at)
					SELECT added.id,s.app_id,s.evolution_version,$6,nullif($3::text,''),nullif($4::text,''),CASE WHEN $3::text<>'' THEN clock_timestamp() END
					FROM added JOIN sessions s ON s.id=added.session_id`, sid, status, actual, expected, execution, c.ID)
			}
			add(base.SessionID, "CANCELED", "", "", 0)
			add(base.SessionID, "COMPLETED_SUPPRESSED", "suppress", "suppress", 1)
			add(winner.SessionID, "COMPLETED_SUPPRESSED", "suppress", "suppress", 2)
			add(base.SessionID, "COMPLETED", "publish", "publish", 1)
			add(winner.SessionID, "COMPLETED", "publish", "publish", 2)
			if kind == "events" {
				hold() // Chat outcomes are still in the observation inbox.
				f.tick()
			}
			add(winner.SessionID, "COMPLETED_SUPPRESSED", "", "", 2)
			b := wire.BriefingCohort{TruePositives: 1, TrueNegatives: 1}
			w := b
			w.Pending = 1
			check(b, w)
			hold() // All minima met, but one suppressed batch still lacks a review.
			add(base.SessionID, "QUEUED", "", "", 0)
			add(base.SessionID, "COMPLETED", "suppress", "suppress", 1)
			add(winner.SessionID, "COMPLETED_SUPPRESSED", "suppress", "suppress", 1)
			add(winner.SessionID, "COMPLETED", "publish", "publish", 0)
			b.Pending = 2
			w.Pending = 3
			check(b, w)
			hold()
			// A terminal contradiction cannot be substituted for a success.
			// Pending reviews also cannot dilute a real failure regression.
			add(base.SessionID, "COMPLETED", "publish", "suppress", 1)
			add(winner.SessionID, "COMPLETED_SUPPRESSED", "suppress", "publish", 2)
			add(winner.SessionID, "FAILED", "", "", 0)
			add(winner.SessionID, "QUARANTINED_POISON_PILL", "", "", 2)
			b.FalsePositives = 1
			w.FalseNegatives = 1
			w.Failed = 2
			check(b, w)
			if n, err := f.storage.Watch(ctx); err != nil || n != 1 {
				t.Fatal("review or failure veto lost", n, err)
			}
			rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
			if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack || rows[0].Reason != "canary briefing or conversation regression exceeded policy" {
				t.Fatal("wrong rollout outcome", err)
			}
		})
	}
}
