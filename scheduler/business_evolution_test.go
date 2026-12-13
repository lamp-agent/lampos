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

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := (Pulse{DB: db}).Tick(ctx); err != nil {
				t.Error(fmt.Errorf("replica %d: %w", i, err))
			}
		}()
	}
	wg.Wait()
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

// Pin the gate from the admitted votes, not from the kinds of cases in the
// suite. A reviewed missed alert and a conversation vote can share a batch.
func TestBusinessVotesPinTrainingGate(t *testing.T) {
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
		if _, err = repo.CommitRunStep(ctx, *run, store.RunStep{Status: status, Checkpoint: json.RawMessage(checkpoint)}); err != nil {
			t.Fatal(err)
		}
		return run.ID
	}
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
			body := fmt.Sprintf(`{"external_event_id":%q,"trigger_revision":1,"payload":{}}`, tc.name)
			if _, err := control.Ingest(ctx, c, tr.ID, []byte(body), ""); err != nil {
				t.Fatal(err)
			}
			if stats, err := (Pulse{DB: f.db}).Tick(ctx); err != nil || stats.Fired != 1 {
				t.Fatalf("%s: fire %+v, %v", tc.name, stats, err)
			}
			if err := repo.ReviewBriefing(as, c.Owner, complete(store.RunCompletedSuppressed), api.BriefingReview{Expected: "publish"}); err != nil {
				t.Fatal(err)
			}
			votes++
		}
		if tc.chat {
			if _, err := repo.Ingress(ctx, store.ExternalMessage{Owner: c.Owner, AgentID: managedFixtureAgent, AppID: "orders",
				ExternalSessionKey: "chat", Topology: "DIRECT", UpsertSession: true, Participant: actor,
				ExternalMessageID: tc.name, Text: "Total?"}); err != nil {
				t.Fatal(err)
			}
			if err := repo.RecordNegativeFeedbackWithReason(as, c.Owner, complete(store.RunCompleted), tc.reason); err != nil {
				t.Fatal(err)
			}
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
