package storage

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

func TestBusinessFeedbackCheckpoint(t *testing.T) {
	suite := &wire.AgentSuiteRef{Version: 1, CaseCount: 2}
	valid := wire.Campaign{AgentID: "editor", AgentSuite: suite, BusinessFeedbackCount: 2}
	for _, tc := range []struct {
		policy string
		want   wire.FeedbackGate
	}{
		{`{"_business_feedback_reasons":{"false_negative":1}}`, 0},
		{`{"_business_feedback_reasons":{"wrong_tool":1,"missed_context":1}}`, 0},
		{`{"_briefing_gate":"training_decisions_v1","_business_feedback_reasons":{"false_negative":1,"wrong_tool":1}}`, wire.RequireMissedAlert},
		{`{"_briefing_gate":"training_decisions_v1","_business_feedback_reasons":{"false_positive":2}}`, wire.RequireUnwantedAlert},
		{`{"_briefing_gate":"training_decisions_v1","_business_feedback_reasons":{"false_positive":1,"false_negative":1}}`, wire.RequireMissedAlert | wire.RequireUnwantedAlert},
		{`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"false_negative":1,"wrong_tool":1}}`, wire.RequireMissedAlert | wire.RequireWrongTool},
		{`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"false_positive":1,"missed_context":1}}`, wire.RequireUnwantedAlert | wire.RequireMissedContext},
		{`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"incorrect_answer":1,"slow_response":1}}`, wire.RequireIncorrectAnswer},
		{`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"incomplete_task":1}}`, wire.RequireIncompleteTask},
		{`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"wrong_tool":1,"missed_context":1}}`, wire.RequireWrongTool | wire.RequireMissedContext},
		{`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_negative":1}}`, wire.RequireBriefingRepair | wire.RequireMissedAlert},
		{`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_positive":1,"slow_response":1}}`, wire.RequireBriefingRepair | wire.RequireUnwantedAlert},
		{`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_negative":1,"false_positive":1}}`, wire.RequireBriefingRepair | wire.RequireMissedAlert | wire.RequireUnwantedAlert},
		{`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_negative":1,"wrong_tool":1}}`, wire.RequireBriefingRepair | wire.RequireMissedAlert | wire.RequireWrongTool},
		{`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"incorrect_briefing":2}}`, wire.RequireBriefingRepair | wire.RequireIncorrectBriefing},
		{`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"incorrect_briefing":1,"incorrect_answer":1}}`, wire.RequireBriefingRepair | wire.RequireIncorrectBriefing | wire.RequireIncorrectAnswer},
		{`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"incorrect_briefing":1,"false_positive":1}}`, wire.RequireBriefingRepair | wire.RequireIncorrectBriefing | wire.RequireUnwantedAlert},
	} {
		c := valid
		if err := readCampaignCheckpoint(&c, []byte(tc.policy), true); err != nil || c.FeedbackGate != tc.want {
			t.Fatal("unexpected feedback requirement", c.FeedbackGate, err)
		}
		public, err := json.Marshal(c)
		if err != nil || strings.Contains(string(public), "FeedbackGate") || strings.Contains(string(public), "feedback_gate") ||
			strings.Contains(string(public), "briefing_gate") || strings.Contains(string(public), "training_checks_v2") ||
			strings.Contains(string(public), "training_repairs_v3") || strings.Contains(string(public), "training_content_v4") {
			t.Fatal("private policy marker escaped")
		}
	}
	for _, policy := range []string{
		"null", "[]",
		`{"_briefing_gate":"training_decisions_v1"}`,
		`{"_briefing_gate":"training_decisions_v1","_business_feedback_reasons":{"wrong_tool":2}}`,
		`{"_briefing_gate":"training_checks_v2"}`,
		`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"false_negative":1,"false_positive":1}}`,
		`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"false_negative":1,"slow_response":1}}`,
		`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"slow_response":1}}`,
		`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"wrong_tool":1,"private-customer":1}}`,
		`{"_briefing_gate":"training_checks_v2","_Briefing_Gate":"training_decisions_v1","_business_feedback_reasons":{"false_negative":1,"wrong_tool":1}}`,
		`{"_briefing_gate":"training_repairs_v3"}`,
		`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"wrong_tool":1,"incorrect_answer":1}}`,
		`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"slow_response":1}}`,
		`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_positive":0}}`,
		`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"false_positive":1,"private-customer":1}}`,
		`{"_business_feedback_reasons":{"incorrect_briefing":1}}`,
		`{"_briefing_gate":"training_decisions_v1","_business_feedback_reasons":{"incorrect_briefing":1,"false_negative":1}}`,
		`{"_briefing_gate":"training_checks_v2","_business_feedback_reasons":{"incorrect_briefing":1,"incorrect_answer":1}}`,
		`{"_briefing_gate":"training_repairs_v3","_business_feedback_reasons":{"incorrect_briefing":1,"false_positive":1}}`,
		`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"false_negative":1,"incorrect_answer":1}}`,
		`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"incorrect_briefing":0}}`,
		`{"_briefing_gate":"training_content_v4","_business_feedback_reasons":{"incorrect_briefing":2,"false_positive":1}}`,
		`{"_briefing_gate":null,"_business_feedback_reasons":{"wrong_tool":1}}`,
		`{"_briefing_gate":2,"_business_feedback_reasons":{"wrong_tool":1}}`,
		`{"_briefing_gate":"unknown","_business_feedback_reasons":{"false_positive":1}}`,
		`{"_BRIEFING_gate":"training_decisions_v1","_business_feedback_reasons":{"false_positive":1}}`,
		`{"_business_feedback_reasons":null}`,
		`{"_business_feedback_reasons":[]}`,
		`{"_business_feedback_reasons":{"private-customer":1}}`,
		`{"_business_feedback_reasons":{"wrong_tool":0}}`,
		`{"_business_feedback_reasons":{"wrong_tool":-1}}`,
		`{"_business_feedback_reasons":{"wrong_tool":1.5}}`,
		`{"_business_feedback_reasons":{"wrong_tool":"1"}}`,
		`{"_business_feedback_reasons":{"wrong_tool":null}}`,
		`{"_business_feedback_reasons":{"wrong_tool":{"private-customer":1}}}`,
		`{"_business_feedback_reasons":{"wrong_tool":19223372036854775807}}`,
		`{"_business_feedback_reasons":{"wrong_tool":1,"missed_context":2}}`,
		`{"_business_feedback_reasons":{"wrong_tool":1},"_BUSINESS_FEEDBACK_REASONS":{"slow_response":2}}`,
		`{"_training_partition":"conversation-v1","_Training_Partition":"old"}`,
	} {
		c := valid
		err := readCampaignCheckpoint(&c, []byte(policy), true)
		if !errors.Is(err, api.ErrConflict) || c.BusinessFeedbackReasons != nil || c.FeedbackGate != 0 || strings.Contains(err.Error(), "private-customer") {
			t.Fatalf("invalid private checkpoint was accepted or disclosed: %s", policy)
		}
	}
	for _, tc := range []struct {
		count int
		app   bool
		agent string
		suite *wire.AgentSuiteRef
	}{
		{-1, true, "editor", suite},
		{65, true, "editor", suite},
		{1, false, "editor", suite},
		{1, true, "editor", nil},
		{1, true, "editor", &wire.AgentSuiteRef{DiagnosticOnly: true}},
		{1, true, "sys.writer", suite},
	} {
		c := wire.Campaign{AgentID: tc.agent, AgentSuite: tc.suite, BusinessFeedbackCount: tc.count}
		if err := readCampaignCheckpoint(&c, []byte("{}"), tc.app); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("invalid business evidence context accepted: %+v", tc)
		}
	}
	c := valid
	if err := readCampaignCheckpoint(&c, []byte("{}"), true); err != nil || c.BusinessFeedbackReasons != nil || c.TrainingPartition != "" {
		t.Fatal("legacy aggregate counts must not acquire invented labels or a partition", err)
	}
}

func TestBusinessFeedbackCorruptSnapshotPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, s, a := t.Context(), f.storage, f.a
	c, err := s.Trigger(ctx, a.scope, a.agent, "manual")
	if err != nil || c.BusinessFeedbackCount != 0 {
		t.Fatal("create manual campaign", err)
	}
	// No votes were admitted. Even an otherwise valid label cannot be
	// projected or leased from a damaged private checkpoint.
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_business_feedback_reasons}','{"wrong_tool":1}'::jsonb) WHERE id=$1`, c.ID)
	if rows, err := s.List(ctx, a.scope, a.agent); !errors.Is(err, api.ErrConflict) || len(rows) != 0 {
		t.Fatal("projected invented feedback", err)
	}
	if lease, err := s.Claim(ctx, "replacement", time.Minute); !errors.Is(err, errFeedbackCheckpoint) || lease != nil {
		t.Fatal("leased invented feedback", err)
	}
	if rows, err := s.List(ctx, a.scope, a.agent); err != nil || len(rows) != 1 || rows[0].Status != wire.Failed ||
		rows[0].Reason != invalidFeedbackCheckpoint || rows[0].BusinessFeedbackReasons != nil || rows[0].BusinessFeedbackCount != 0 {
		t.Fatal("corrupt feedback did not leave a safe failure receipt", err)
	}
	next, err := s.Trigger(ctx, a.scope, a.agent, "next")
	if err != nil || next.ID == c.ID {
		t.Fatal("corrupt campaign held the admission slot", err)
	}
	// An unrelated checkpoint conflict cannot take the same terminal path.
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_training_partition}','[]'::jsonb) WHERE id=$1`, next.ID)
	if lease, err := s.Claim(ctx, "other", time.Minute); !errors.Is(err, api.ErrConflict) || errors.Is(err, errFeedbackCheckpoint) || lease != nil {
		t.Fatal("misclassified a training checkpoint", err)
	}
	f.exec(`UPDATE evolution_campaigns SET policy=policy-'_training_partition' WHERE id=$1`, next.ID)
	if lease, err := s.Claim(ctx, "other", time.Minute); err != nil || lease == nil || lease.Campaign.ID != next.ID {
		t.Fatal("corrupt campaign blocked the next valid claim", err)
	}
}

func TestBusinessFeedbackFailureUsesCurrentLeasePostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, s, a := t.Context(), f.storage, f.a
	r := f.submit(f.owner, "private-room", "message", 1)
	if err := store.NewPostgres(f.db).RecordNegativeFeedbackWithReason(api.WithInitiatingParticipant(ctx, f.actor), f.owner, r.RunID, api.FeedbackWrongTool); err != nil {
		t.Fatal(err)
	}
	f.tick()
	l, err := s.Claim(ctx, "original", time.Minute)
	if err != nil || l == nil || l.Campaign.BusinessFeedbackCount != 1 {
		t.Fatal("original claim", err)
	}
	id := l.Campaign.ID
	l.Campaign.TrainingPartition = arena.ConversationPartition
	proposals, err := s.SaveProposals(ctx, *l, "Use label policy", []wire.Proposal{appendGuidance(t, l, "Check formatting."), appendGuidance(t, l, "Check inputs.")})
	if err != nil || len(proposals) != 2 {
		t.Fatal("save candidates", err)
	}
	if err := s.RecordFeedbackGap(ctx, *l, wire.RequireWrongTool); !errors.Is(err, api.ErrConflict) {
		t.Fatal("discarded existing candidates as a pre-synthesis gap", err)
	}
	// A rejection can inform later synthesis. It must prove it ran under
	// the frozen gate even though it can never authorize rollout itself.
	if err := s.Score(ctx, *l, proposals[0].Version, wire.Scorecard{Verdict: wire.Rejected}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stored a rejection without the required feedback receipt", err)
	}
	expire := func() {
		f.exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", id)
	}
	expire()
	replacement, err := s.Claim(ctx, l.Worker, time.Minute)
	if err != nil || replacement == nil || replacement.Epoch <= l.Epoch {
		t.Fatal("replacement claim", err)
	}
	// A returning process with the same worker name may not use the old
	// epoch to discard a replacement worker's candidates.
	if err := s.Fail(ctx, *l, invalidFeedbackCheckpoint); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale lease retired active candidates", err)
	}
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_business_feedback_reasons}','{"wrong_tool":2}'::jsonb) WHERE id=$1`, id)
	if got, err := s.Claim(ctx, "observer", time.Minute); err != nil || got != nil {
		t.Fatal("active lease was preempted", err)
	}
	f.exec("UPDATE tenant_apps SET status='DISABLED' WHERE id='business'")
	if changed, err := s.Watch(ctx); err != nil || changed != 0 {
		t.Fatal("watcher retired a damaged checkpoint under an active worker", changed, err)
	}
	if err := s.Renew(ctx, *replacement, time.Minute); err != nil {
		t.Fatal("watcher fenced the current lease", err)
	}
	checkState := func(state string) {
		t.Helper()
		var n int
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM evolution_candidates c JOIN agent_versions v
			ON c.agent_id=v.agent_id AND c.candidate_version=v.version WHERE c.campaign_id=$1 AND v.lifecycle_state=$2`, id, state).Scan(&n); err != nil || n != len(proposals) {
			t.Fatal("incorrect candidate state", state, n, err)
		}
	}
	checkState("CANDIDATE")
	expire()
	if got, err := s.Claim(ctx, "observer", time.Minute); !errors.Is(err, errFeedbackCheckpoint) || got != nil {
		t.Fatal("corrupt aggregate survived takeover", err)
	}
	checkState("REJECTED_BY_GATE")
	if err := s.Renew(ctx, *replacement, time.Minute); !errors.Is(err, api.ErrConflict) {
		t.Fatal("renewed a retired lease", err)
	}
	if rows, err := s.List(ctx, a.scope, a.agent); err != nil || len(rows) != 1 || rows[0].Status != wire.Failed || rows[0].BusinessFeedbackReasons != nil || rows[0].BusinessFeedbackCount != 0 {
		t.Fatal("projected votes after corrupt takeover", err)
	}
}

type voteArchitect struct {
	providers.Loopback
	t        *testing.T
	calls    int
	expected map[string]int
	question string
}

func (a *voteArchitect) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	a.calls++
	raw := q.Messages[1].Parts[0].Text
	var request struct {
		Generation int            `json:"generation"`
		Count      int            `json:"business_feedback_count"`
		Reasons    map[string]int `json:"business_feedback_reasons"`
		Signals    map[string]int `json:"signal_counts"`
		Examples   []struct {
			Prompt string `json:"prompt"`
		} `json:"task_prompts"`
	}
	if json.Unmarshal([]byte(raw), &request) != nil || request.Generation != a.calls || request.Count != 3 ||
		!maps.Equal(request.Reasons, a.expected) || len(request.Signals) != 0 || len(request.Examples) != 1 ||
		!strings.HasPrefix(request.Examples[0].Prompt, "Document label for ") {
		a.t.Fatal("incorrect campaign snapshot or training observations")
	}
	if a.calls == 1 {
		a.question = request.Examples[0].Prompt
	}
	if a.question != request.Examples[0].Prompt {
		a.t.Fatal("feedback changed the training split")
	}
	for _, private := range []string{"Confidential customer data", "private-room", "private-message", "buyer", "verified", "_business_feedback_reasons"} {
		if strings.Contains(raw, private) {
			a.t.Fatal("private business or evaluation data in architect context")
		}
	}
	reply := `{"diagnosis":"Check output form.","proposals":[{"prompt_append":"Check format."},{"sandbox_policy":"PERSONAL_COMPUTER"}]}`
	if a.calls == 2 {
		reply = `{"diagnosis":"Check document labels.","proposals":[{"prompt_append":"Check inputs."},{"prompt_append":"Check format."}]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: reply}}}, FinishReason: "stop"}, nil
}

// Exercise the real vote journal, Scheduler, SQL checkpoint, worker,
// evaluation driver and architect prompt. Only inference is deterministic.
func TestBusinessFeedbackFrozenThroughTakeover(t *testing.T) {
	for _, scenario := range []string{"unversioned", "training_checks_v2", "downgraded-on-takeover"} {
		t.Run(scenario, func(t *testing.T) { testBusinessFeedbackFrozenThroughTakeover(t, scenario) })
	}
}

func testBusinessFeedbackFrozenThroughTakeover(t *testing.T, scenario string) {
	f := newBusinessFixture(t)
	ctx, db, s, a := t.Context(), f.db, f.storage, f.a
	policy, err := s.GetPolicy(ctx, a.scope, a.agent)
	if err != nil {
		t.Fatal(err)
	}
	policy.MaxGenerations = 2
	policy.SignalThreshold = 3
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	repo := store.NewPostgres(db)
	vote := func(id string, reason api.FeedbackReason) {
		t.Helper()
		r := f.submit(f.owner, "private-room-"+id, "private-message-"+id, 1)
		if err := repo.RecordNegativeFeedbackWithReason(api.WithInitiatingParticipant(ctx, f.actor), f.owner, r.RunID, reason); err != nil {
			t.Fatal(err)
		}
	}
	expected := map[string]int{"incorrect_answer": 1, "slow_response": 1}
	gate := wire.RequireIncorrectAnswer
	legacy := scenario == "unversioned"
	if legacy {
		vote("one", api.FeedbackWrongTool)
		vote("three", api.FeedbackMissedContext)
		expected, gate = map[string]int{"wrong_tool": 1, "missed_context": 1}, 0
	} else {
		vote("one", api.FeedbackIncorrectAnswer)
		vote("three", api.FeedbackSlowResponse)
	}
	vote("two", "")
	f.tick()
	if legacy {
		// Originally ordinary labels were informational even if the suite
		// had no such checks. Do not reinterpret them during takeover.
		f.exec("UPDATE evolution_campaigns SET policy=policy-'_briefing_gate' WHERE agent_id=$1", a.agent)
	}
	snapshot := func(status string) wire.Campaign {
		t.Helper()
		rows, err := s.List(ctx, a.scope, a.agent)
		if err != nil || len(rows) != 1 || rows[0].Status != status || rows[0].FeedbackGate != gate ||
			rows[0].BusinessFeedbackCount != 3 || !maps.Equal(rows[0].BusinessFeedbackReasons, expected) || len(rows[0].CaseIDs) > 0 {
			t.Fatal("campaign lost its classified or unclassified votes", status, err)
		}
		data, err := json.Marshal(rows[0])
		if err != nil || strings.Count(string(data), `"business_feedback_reasons"`) != 1 ||
			strings.Contains(string(data), "_business_feedback_reasons") || strings.Contains(string(data), "_briefing_gate") || strings.Contains(string(data), "private-room") ||
			strings.Contains(string(data), "private-message") || strings.Contains(string(data), "Confidential customer data") {
			t.Fatal("incorrect public feedback projection", err)
		}
		return rows[0]
	}
	c := snapshot(wire.Queued)
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("vote", &suiteReplay{})
	driver := env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy)
	arch := &voteArchitect{t: t, expected: expected}
	resolve := func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.EvolutionArchitect {
			return nil, api.ErrForbidden
		}
		return arch, nil
	}
	worker := pipeline.Worker{ID: "first", Store: lostFixtureScore{s}, Miner: noDiagnosticTraining{t}, Mutator: mutator.Service{Resolve: resolve}, Arena: arena.New(driver)}
	if claimed, err := worker.RunOnce(ctx); !claimed || !errors.Is(err, lostFixtureReply) {
		t.Fatal("first worker", err)
	}
	snapshot(wire.Running)
	// A late vote belongs to a future campaign. It must not change the
	// frozen feedback, even after a worker replacement and another round.
	vote("later", api.FeedbackWrongTool)
	f.tick()
	f.exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID)
	worker.ID, worker.Store, worker.Arena = "replacement", NewPostgres(db), arena.New(driver)
	if scenario == "downgraded-on-takeover" {
		// The first rejected score still carries the original gate. Do not
		// accept it as a control for an unversioned replacement campaign.
		f.exec("UPDATE evolution_campaigns SET policy=policy-'_briefing_gate' WHERE id=$1", c.ID)
		gate = 0
		if claimed, err := worker.RunOnce(ctx); !claimed || !errors.Is(err, api.ErrConflict) {
			t.Fatal("downgraded assessment resumed", err)
		}
		failed := snapshot(wire.Failed)
		if failed.Reason != "invalid_agent_suite_baseline" || arch.calls != 1 || failed.Winner != 0 {
			t.Fatal("downgraded assessment reached synthesis or promotion")
		}
		return
	}
	if claimed, err := worker.RunOnce(ctx); !claimed || err != nil {
		t.Fatal("replacement", err)
	}
	c = snapshot(wire.PendingApproval)
	if arch.calls != 2 || c.Winner != 3 || len(c.Candidates) != 4 || c.Candidates[0].Score == nil || c.Candidates[0].Score.Verdict != wire.Rejected || c.Candidates[2].Score == nil || c.Candidates[2].Score.Verdict != wire.Passed {
		t.Fatal("votes replaced measured improvement or changed manual approval")
	}
	if !legacy {
		var saved []byte
		if err := db.QueryRowContext(ctx, "SELECT policy FROM evolution_campaigns WHERE id=$1", c.ID).Scan(&saved); err != nil {
			t.Fatal(err)
		}
		// Either substitution yields a well-formed checkpoint by itself.
		// Neither describes the evidence already recorded by the workers.
		for _, change := range []string{
			`UPDATE evolution_campaigns SET policy=policy-'_briefing_gate' WHERE id=$1`,
			`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_business_feedback_reasons}','{"wrong_tool":1,"slow_response":1}'::jsonb) WHERE id=$1`,
		} {
			f.exec(change, c.ID)
			if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
				t.Fatal("approved a different feedback requirement", err)
			}
			f.exec("UPDATE evolution_campaigns SET policy=$2::jsonb WHERE id=$1", c.ID, string(saved))
			snapshot(wire.PendingApproval)
		}
	}
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil {
		t.Fatal(err)
	}
	snapshot(wire.CanaryActive)
}

func TestBusinessFeedbackCorruptRolloutPostgres(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, db, s, a := t.Context(), f.db, f.storage, f.a
	live, _, _ := f.promotionReady(t)

	// A conflict in an unrelated checkpoint must not turn into a rollback.
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_training_partition}','[]'::jsonb) WHERE id=$1`, live.ID)
	if n, err := s.Watch(ctx); n != 0 || !errors.Is(err, api.ErrConflict) {
		t.Fatal("misclassified a training checkpoint", n, err)
	}
	// A v2 marker with only a latency vote is invalid. Leave the corrupt
	// checkpoint on disk and ensure it cannot block the next Agent's watch.
	f.exec(`UPDATE evolution_campaigns SET policy=policy||jsonb_build_object('_training_partition',$2::text,
		'_briefing_gate','training_checks_v2','_business_feedback_reasons','{"slow_response":1}'::jsonb) WHERE id=$1`, live.ID, arena.ConversationPartition)
	other := a
	other.agent = "independent-reviewer"
	f.exec(`WITH d AS (
		INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype,evolution_policy)
		SELECT $2,owner_user_id,visibility,archetype,evolution_policy FROM agent_definitions WHERE id=$1 RETURNING id)
		INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
		SELECT d.id,1,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids
		FROM d,agent_versions WHERE agent_id=$1 AND version=1`, a.agent, other.agent)
	healthy := approveCohortFixture(t, db, s, other, 2, "healthy")
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("corrupt canary blocked the watch batch", n, err)
	}
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack || rows[0].Reason != invalidFeedbackCheckpoint ||
		rows[0].BusinessFeedbackCount != 0 || rows[0].BusinessFeedbackReasons != nil {
		t.Fatal("corrupt feedback canary was not retired safely", err)
	}
	var fenced bool
	if err := db.QueryRowContext(ctx, `SELECT v.lifecycle_state='ARCHIVED' AND v.rolled_back AND c.policy->>'_briefing_gate'='training_checks_v2'
		FROM evolution_campaigns c JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=c.winner WHERE c.id=$1`, live.ID).Scan(&fenced); err != nil || !fenced {
		t.Fatal("failed to fence the affected candidate or preserve its checkpoint", err)
	}
	rows, err = s.List(ctx, other.scope, other.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.CanaryActive || !rows[0].UpdatedAt.After(healthy.UpdatedAt) {
		t.Fatal("unrelated Agent was not watched normally", err)
	}
	// Revocation also visits pending work. A damaged, never-activated
	// candidate can only be rejected, never rolled back as a live version.
	pending := pendingCohortFixture(t, db, s, a, 9, "pending")
	f.exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_briefing_gate}','null'::jsonb) WHERE id=$1`, pending.ID)
	f.exec("UPDATE tenant_apps SET status='DISABLED' WHERE id='business'")
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("corrupt pending approval blocked revocation", n, err)
	}
	rows, err = s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 2 || rows[0].ID != pending.ID || rows[0].Status != wire.Rejected || rows[0].Reason != invalidFeedbackCheckpoint {
		t.Fatal("revoked pending approval not rejected", err)
	}
}
