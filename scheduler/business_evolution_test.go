package scheduler

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestBusinessVotesScheduleSuiteOnceAndNeverBecomeTrainingCases(t *testing.T) {
	db, creator, _ := fixture(t)
	ctx := t.Context()
	repo := store.NewPostgres(db)
	const agent = "business-expert"
	if _, err := repo.AgentRegistry().Create(ctx, creator.Owner,
		registry.Definition{ID: agent, Archetype: registry.TaskSpecialist, Visibility: registry.Private},
		registry.Version{SystemPrompt: "Summarize invoices."}); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	count := func(want int, q string) {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+q).Scan(&n); err != nil || n != want {
			t.Fatalf("expected %d rows in %s, got %d, %v", want, q, n, err)
		}
	}
	exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","signal_threshold":2,"allowed_targets":["PROMPT"]}' WHERE id=$1`, agent)
	for _, app := range []string{"yes", "no"} {
		exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,
			developer_user_id,developer_agent_id,developer_canary_enabled)
			SELECT $1,$1,sha256(convert_to($1,'UTF8')),jsonb_build_array(id),'ACTIVE',true,owner_user_id,id,$2
			FROM agent_definitions WHERE id=$3`, app, app == "yes", agent)
	}
	tick := func() {
		t.Helper()
		if _, err := (Pulse{DB: db}).Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	vote := func(app, msg, speaker, timing string, reason api.FeedbackReason) {
		t.Helper()
		o := api.Scope{TenantID: "app." + app, UserID: "end-user"}
		if _, _, err := repo.EnsureDot(ctx, o); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.AgentRegistry().EnsureInstalled(ctx, o, agent); err != nil {
			t.Fatal(err)
		}
		participant := api.Participant{ActorID: "sender", ActorType: speaker, DisplayName: "Member"}
		req := store.ExternalMessage{Owner: o, AgentID: agent, AppID: app, Participant: participant,
			ExternalSessionKey: "team", Topology: "GROUP", UpsertSession: true,
			ExternalMessageID: msg, Text: "private invoice for the customer"}
		receipt, err := repo.Ingress(ctx, req)
		if err != nil || receipt.RunID == "" {
			t.Fatal(receipt, err)
		}
		claim, err := repo.ClaimRun(ctx, "business-worker", time.Minute)
		if err != nil || claim == nil || claim.ID != receipt.RunID {
			t.Fatalf("claim mismatch %v, %v", claim, err)
		}
		for _, actor := range []api.Participant{{}, {ActorID: "other", ActorType: speaker}, {ActorID: participant.ActorID, ActorType: "AGENT"}} {
			as := ctx
			if actor.ActorID != "" {
				as = api.WithInitiatingParticipant(ctx, actor)
			}
			if err := repo.RecordNegativeFeedback(as, o, claim.ID); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("accepted vote from a non-initiator: %v", err)
			}
		}
		feedback := func() {
			t.Helper()
			for range 2 {
				if err := repo.RecordNegativeFeedbackWithReason(api.WithInitiatingParticipant(ctx, participant), o, claim.ID, reason); err != nil {
					t.Fatal(err)
				}
			}
		}
		if timing != "after" {
			feedback()
			tick()
		}
		if timing == "cancel" {
			if _, err := repo.CancelRun(api.WithInitiatingParticipant(ctx, participant), o, claim.ID); err != nil {
				t.Fatal(err)
			}
			return
		}
		if _, err := repo.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunCompleted,
			Checkpoint: json.RawMessage(`{"agent_version":1,"ModelStep":2}`)}); err != nil {
			t.Fatal(err)
		}
		if timing == "after" {
			feedback()
		}
	}

	vote("no", "ignored", "HUMAN", "after", api.FeedbackIncorrectAnswer)
	vote("yes", "machine", "SYSTEM", "after", api.FeedbackMissedContext)
	vote("yes", "abandoned", "HUMAN", "cancel", api.FeedbackIncompleteTask)
	vote("yes", "first", "HUMAN", "before", api.FeedbackWrongTool)
	vote("yes", "second", "HUMAN", "after", "")
	tick()
	count(2, "evolution_business_runs WHERE negative_at IS NOT NULL")
	count(2, "evolution_run_outcomes WHERE had_friction")
	count(0, "evolution_campaigns")
	count(0, "friction_signals")
	exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,1,'diagnostics',repeat('0',64),1,'[{"id":"math","prompt":"1+1","answer":"2"}]'
		FROM agent_definitions WHERE id=$1`, agent)
	tick()
	count(0, "evolution_campaigns")
	exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,2,'publish-suite',repeat('a',64),2,'[{"id":"math","prompt":"1+1","answer":"2"},{"id":"math2","prompt":"2+2","answer":"4"}]'
		FROM agent_definitions WHERE id=$1`, agent)
	// Votes projected while authorized must not bypass a later revocation.
	const memberBinding = `UPDATE user_agent_bindings SET enabled=$1 WHERE agent_id=$2
		AND user_id IN (SELECT id FROM users WHERE tenant_subject=convert_to('app.yes','UTF8'))`
	exec(memberBinding, false, agent)
	tick()
	count(0, "evolution_campaigns")
	count(0, "evolution_business_runs WHERE consumed_at IS NOT NULL")
	exec(memberBinding, true, agent)

	expectOneBusinessCycle(t, Pulse{DB: db})
	count(1, "evolution_campaigns WHERE business_app_id='yes' AND suite_version=2 AND business_feedback_count=2 AND status='QUEUED' AND harvested_cases='[]'")
	count(1, `evolution_campaigns WHERE policy->'_business_feedback_reasons'='{"wrong_tool":1}'::jsonb AND policy->>'_briefing_gate'='training_checks_v2'`)
	count(0, `agent_definitions WHERE evolution_policy ?| ARRAY['_business_feedback_reasons','_briefing_gate']`)
	count(2, "evolution_business_runs WHERE consumed_at IS NOT NULL")
	count(0, "friction_signals")
	exec("UPDATE evolution_campaigns SET status='REJECTED'")
	vote("yes", "third", "HUMAN", "after", api.FeedbackSlowResponse)
	vote("yes", "fourth", "HUMAN", "after", api.FeedbackSlowResponse)
	tick()
	count(1, "evolution_campaigns")
	exec("UPDATE evolution_campaigns SET created_at=created_at-interval '25 hours'")
	tick()
	count(2, "evolution_campaigns")
	count(1, `evolution_campaigns WHERE status='QUEUED' AND policy->'_business_feedback_reasons'='{"slow_response":2}'::jsonb AND NOT policy ? '_briefing_gate'`)
	count(1, `evolution_campaigns WHERE status='REJECTED' AND policy->'_business_feedback_reasons'='{"wrong_tool":1}'::jsonb AND policy->>'_briefing_gate'='training_checks_v2'`)
	count(4, "evolution_business_runs WHERE consumed_at IS NOT NULL")
	count(0, "friction_signals")
}

func expectOneBusinessCycle(t *testing.T, p Pulse) {
	t.Helper()
	ctx := t.Context()
	var wg sync.WaitGroup
	var cycles [4]int
	for i := range cycles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stats, err := p.Tick(ctx)
			if err != nil {
				t.Errorf("replica %d: %v", i, err)
			}
			cycles[i] = stats.EvolutionCycles
		}()
	}
	wg.Wait()
	admitted := 0
	for _, n := range cycles {
		admitted += n
	}
	if admitted != 1 {
		t.Fatalf("expected one admission across replicas, got %v", cycles)
	}
}

type businessVoteFixture struct {
	managedStreamFixture
	fire   func(string, store.RunStatus) string
	review func(string, string)
	chat   func(string, api.FeedbackReason)
}

func newBusinessVoteFixture(t *testing.T) businessVoteFixture {
	t.Helper()
	ctx := t.Context()
	f := managedStreamApp(t, true)
	c := f.caller
	repo := store.NewPostgres(f.db)
	actor := api.Participant{ActorID: c.ActorID, ActorType: c.ActorType, DisplayName: "Buyer"}
	as := api.WithInitiatingParticipant(ctx, actor)
	f.exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"SUGGEST_ONLY","signal_threshold":1,"allowed_targets":["PROMPT"]}' WHERE id=$1`, managedFixtureAgent)
	f.exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,1,'mixed',repeat('a',64),2,'[
		  {"id":"chat","prompt":"Total?","answer":"10"},
		  {"id":"alert","prompt":"Brief me.","event_payload":"{}","answer":"Shipped"}]'
		FROM agent_definitions WHERE id=$1`, managedFixtureAgent)
	control := &Store{DB: f.db}
	tr, err := control.Create(ctx, c, pulse.Spec{SessionID: f.room("DIRECT", "notifications", c), AgentID: managedFixtureAgent,
		Kind: pulse.EventStream, Instruction: "Brief me.", OperationID: "watch", MaxBatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	complete := func(status store.RunStatus) string {
		t.Helper()
		run, err := repo.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || run == nil {
			t.Fatalf("claim: %v, %v", run, err)
		}
		checkpoint := fmt.Sprintf(`{"agent_version":1,"checkpoint_version":%d}`, api.BriefingCheckpointVersion)
		step := store.RunStep{Status: status, Checkpoint: json.RawMessage(checkpoint)}
		if run.IsProactive() && status == store.RunCompleted {
			room, err := repo.Get(ctx, c.Owner, run.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			id := api.RunEventID(run.ID, run.CheckpointStep+1, 0)
			step.ExpectedHead = room.LastSeq
			step.Events = []harness.SessionEvent{{
				ID: id, Role: api.Assistant, Modality: api.Text, Text: "private-customer-brief", BotHopCount: 1,
				Participant:       &api.Participant{ActorID: managedFixtureAgent, ActorType: "AGENT", DisplayName: "Orders"},
				ExternalMessageID: "lamp:event:" + id,
				Tool:              json.RawMessage(`{"lamp_eval_proactive":true,"lamp_untrusted_source":"derived_answer"}`),
			}}
			step.Stream = []store.RunEvent{{Type: "turn.completed", Data: json.RawMessage(fmt.Sprintf(`{"event_id":%q}`, id))}}
		}
		if _, err = repo.CommitRunStep(ctx, *run, step); err != nil {
			t.Fatal(err)
		}
		return run.ID
	}
	fire := func(name string, status store.RunStatus) string {
		t.Helper()
		body := fmt.Sprintf(`{"external_event_id":%q,"trigger_revision":1,"payload":{}}`, name)
		if _, err := control.Ingest(ctx, c, tr.ID, []byte(body), ""); err != nil {
			t.Fatal(err)
		}
		if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.Fired != 1 || stats.EvolutionCycles != 0 {
			t.Fatalf("%s: fire %+v, %v", name, stats, err)
		}
		return complete(status)
	}
	review := func(run, verdict string) {
		t.Helper()
		if err := repo.ReviewBriefing(as, c.Owner, run, api.BriefingReview{Expected: "publish", ContentVerdict: verdict}); err != nil {
			t.Fatal(err)
		}
	}
	chat := func(name string, reason api.FeedbackReason) {
		t.Helper()
		if _, err := repo.Ingress(ctx, store.ExternalMessage{Owner: c.Owner, AgentID: managedFixtureAgent, AppID: "orders",
			ExternalSessionKey: "chat", Topology: "DIRECT", UpsertSession: true, Participant: actor,
			ExternalMessageID: name, Text: "Total?"}); err != nil {
			t.Fatal(err)
		}
		if err := repo.RecordNegativeFeedbackWithReason(as, c.Owner, complete(store.RunCompleted), reason); err != nil {
			t.Fatal(err)
		}
	}
	return businessVoteFixture{managedStreamFixture: f, fire: fire, review: review, chat: chat}
}

// Pin the gate from the admitted votes, not from the kinds of cases in the
// suite. A reviewed missed alert and a conversation vote can share a batch.
func TestBusinessBriefingAfterEnrollmentCloses(t *testing.T) {
	f := newBusinessVoteFixture(t)
	// The room remains pinned to the candidate that produced earlier receipts.
	f.exec(`INSERT INTO agent_versions(agent_id,version,parent_version,lifecycle_state,system_prompt,
		model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
		SELECT agent_id,2,1,'CANARY',system_prompt,model_role_overrides,harness_defaults,tool_policy,
			mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids FROM agent_versions
		WHERE agent_id=$1 AND version=1`, managedFixtureAgent)
	f.exec(`INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,
			policy,winner,canary_started_at,enrollment_closed_at)
		SELECT u.id,convert_from(u.tenant_subject,'UTF8'),a.id,1,'settle','CANARY_ACTIVE',a.evolution_policy,2,now(),now()
		FROM agent_definitions a JOIN users u ON u.id=a.owner_user_id WHERE a.id=$1`, managedFixtureAgent)
	f.exec("UPDATE sessions SET evolution_version=2 WHERE agent_id=$1 AND app_id='orders'", managedFixtureAgent)
	id := f.fire("outside", store.RunCompleted)
	f.review(id, "correct")
	var ok bool
	err := f.db.QueryRowContext(t.Context(), `SELECT x.campaign_id IS NULL AND x.agent_version=1
		AND x.content_verdict='correct' AND r.agent_version=1 AND r.canary_baseline_epoch=r.lease_epoch
		AND s.evolution_version=2 AND c.enrollment_closed_at IS NOT NULL
		FROM evolution_briefing_reviews x JOIN agent_runs r ON r.id=x.run_id JOIN sessions s ON r.session_id=s.id
		JOIN evolution_campaigns c ON c.agent_id=s.agent_id AND c.business_app_id=s.app_id
		WHERE r.id=$1`, id).Scan(&ok)
	if err != nil || !ok {
		t.Fatal("post-cutoff briefing must be reviewable outside the closed cohort", err)
	}
}

func TestBusinessVotesPinTrainingGate(t *testing.T) {
	ctx := t.Context()
	f := newBusinessVoteFixture(t)
	for _, tc := range []struct {
		name     string
		reason   api.FeedbackReason
		chat     bool
		briefing bool
		gate     string
	}{
		{"legacy", "", true, false, ""},
		{"answer", api.FeedbackIncorrectAnswer, true, false, "training_checks_v2"},
		{"context", api.FeedbackMissedContext, true, false, "training_checks_v2"},
		{"briefing-only", "", false, true, "training_repairs_v3"},
		{"briefing-legacy", "", true, true, "training_repairs_v3"},
		{"briefing-slow", api.FeedbackSlowResponse, true, true, "training_repairs_v3"},
		{"briefing-task", api.FeedbackIncompleteTask, true, true, "training_repairs_v3"},
	} {
		votes := 0
		if tc.briefing {
			f.review(f.fire(tc.name, store.RunCompletedSuppressed), "")
			votes++
		}
		if tc.chat {
			f.chat(tc.name, tc.reason)
			votes++
		}
		if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.EvolutionCycles != 1 {
			t.Fatalf("%s: admission %+v, %v", tc.name, stats, err)
		}
		var gate string
		var present, missed, classified bool
		err := f.db.QueryRowContext(ctx, `SELECT coalesce(policy->>'_briefing_gate',''),policy ? '_briefing_gate',
			coalesce(policy->'_business_feedback_reasons' @> '{"false_negative":1}',false),
			coalesce(policy->'_business_feedback_reasons' @> jsonb_build_object($2::text,1),false)
			FROM evolution_campaigns WHERE status='QUEUED' AND business_feedback_count=$1`, votes, tc.reason).Scan(&gate, &present, &missed, &classified)
		if err != nil || gate != tc.gate || present != (tc.gate != "") || missed != tc.briefing || classified != (tc.reason != "") {
			t.Fatalf("%s: got gate %q (present=%t), missed=%t, classified=%t, err=%v", tc.name, gate, present, missed, classified, err)
		}
		// Advance to another eligible batch without waiting for the cooldown.
		f.exec(`UPDATE evolution_campaigns SET status='REJECTED',created_at=created_at-interval '25 hours' WHERE status='QUEUED'`)
	}
}

func TestBusinessVotesBriefingContent(t *testing.T) {
	ctx := t.Context()
	f := newBusinessVoteFixture(t)
	tick := func(want int) {
		t.Helper()
		if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.EvolutionCycles != want {
			t.Fatalf("expected %d admissions, got %+v, %v", want, stats, err)
		}
	}
	checkBatch := func(votes int, reasons string) {
		t.Helper()
		var ok bool
		err := f.db.QueryRowContext(ctx, `SELECT count(*)=1 AND bool_and(
			business_feedback_count=$1 AND policy->'_business_feedback_reasons'=$2::jsonb
			AND policy->>'_briefing_gate'='training_content_v4' AND harvested_cases='[]'
			AND policy::text NOT LIKE '%private-customer-brief%')
			FROM evolution_campaigns WHERE status='QUEUED'`, votes, reasons).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("expected one content gate with %d votes and reasons %s: %v", votes, reasons, err)
		}
		f.exec(`UPDATE evolution_campaigns SET status='REJECTED',created_at=created_at-interval '25 hours' WHERE status='QUEUED'`)
	}

	f.review(f.fire("correct", store.RunCompleted), "correct")
	f.review(f.fire("ungraded", store.RunCompleted), "")
	incorrect := f.fire("wrong-copy", store.RunCompleted)
	f.review(incorrect, "incorrect")
	f.review(incorrect, "incorrect")
	f.review(incorrect, "")
	const memberBinding = `UPDATE user_agent_bindings SET enabled=$1 WHERE agent_id=$2
		AND user_id IN (SELECT id FROM users WHERE tenant_subject=convert_to('app.orders','UTF8'))`
	f.exec(memberBinding, false, managedFixtureAgent)
	tick(0)
	f.exec(memberBinding, true, managedFixtureAgent)
	tick(1)
	checkBatch(1, `{"incorrect_briefing":1}`)
	tick(0)

	// An experiment review belongs only to that experiment.
	experiment := f.fire("experiment", store.RunCompleted)
	f.review(experiment, "incorrect")
	f.exec(`UPDATE evolution_briefing_reviews SET campaign_id=(SELECT id FROM evolution_campaigns) WHERE run_id=$1`, experiment)
	tick(0)

	// An old publish decision gains new evidence when the human grades
	// the text. The new grade must cross the previous cycle's watermark.
	late := f.fire("late", store.RunCompleted)
	f.review(late, "")
	f.exec(`UPDATE evolution_briefing_reviews SET reviewed_at=clock_timestamp()-interval '26 hours' WHERE run_id=$1`, late)
	f.exec(`UPDATE agent_definitions SET evolution_policy=jsonb_set(evolution_policy,'{signal_threshold}','3') WHERE id=$1`, managedFixtureAgent)
	f.review(f.fire("missed", store.RunCompletedSuppressed), "")
	f.chat("wrong-tool", api.FeedbackWrongTool)
	tick(0)
	f.review(late, "incorrect")
	f.review(late, "incorrect")
	expectOneBusinessCycle(t, Pulse{DB: f.db})
	checkBatch(3, `{"false_negative":1,"incorrect_briefing":1,"wrong_tool":1}`)
	var content, missed, total int
	err := f.db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE content_verdict='incorrect' AND campaign_id IS NULL),
		count(*) FILTER (WHERE actual_decision<>expected_decision),count(*)
		FROM evolution_briefing_reviews WHERE consumed_at IS NOT NULL`).Scan(&content, &missed, &total)
	if err != nil || content != 2 || missed != 1 || total != 3 {
		t.Fatalf("consumed content=%d, missed=%d, total=%d, err=%v", content, missed, total, err)
	}
	f.exec(`UPDATE agent_definitions SET evolution_policy=jsonb_set(evolution_policy,'{signal_threshold}','1') WHERE id=$1`, managedFixtureAgent)
	tick(0)
}
