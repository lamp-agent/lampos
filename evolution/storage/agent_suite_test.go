package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
)

func suiteInput() wire.AgentSuiteInput {
	return wire.AgentSuiteInput{OperationID: "create", Cases: []wire.AgentSuiteCase{
		{ID: "invoice", Prompt: "Document label for invoice", Answer: "verified", MustPass: true, MaxSteps: 2},
		{ID: "report", Prompt: "Document label for report", Answer: "verified", MustPass: true},
	}}
}

func TestPostgresAgentSuiteUnicodeConversationParity(t *testing.T) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	var spaces strings.Builder
	for r := rune(1); r <= unicode.MaxRune; r++ {
		if unicode.IsSpace(r) {
			spaces.WriteRune(r)
		}
	}
	// NBSP, narrow no-break space and every Go White_Space code point
	// appear in both the initial prompt and the subsequent user turn.
	input := wire.AgentSuiteInput{OperationID: "unicode", Cases: []wire.AgentSuiteCase{
		{ID: "one", Prompt: "RÉSUMÉ 预算", Followups: []string{"Which column?"}, Answer: "a"},
		{ID: "two", Prompt: "résumé" + spaces.String() + "预算", Followups: []string{"which\u202fcolumn?\u00a0"}, Answer: "b"},
	}}
	for _, different := range []bool{false, true} {
		if different {
			input.Cases[1].Followups = []string{"Which number?"}
			input.OperationID = "different"
		}
		expected, err := input.Normalized()
		if err != nil || expected.DiagnosticOnly == different {
			t.Fatal("wrong Go split", err)
		}
		ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
		if err != nil || ref.DiagnosticOnly != expected.DiagnosticOnly {
			t.Fatal("service and PG disagree", err)
		}
		body, err := json.Marshal(expected.Cases)
		if err != nil {
			t.Fatal(err)
		}
		var eligible bool
		// A direct import cannot force eligibility or suppress a real holdout
		// by writing the derived flag itself.
		if err := db.QueryRowContext(ctx, `INSERT INTO evolution_agent_suites
 (user_id,agent_id,version,operation_id,digest,case_count,cases,canary_eligible)
 VALUES ($1,$2,$3,$4,$5,2,$6,$7) RETURNING canary_eligible`, a.user, a.agent, ref.Version+1, "direct-"+input.OperationID, expected.Digest, string(body), !different).Scan(&eligible); err != nil || eligible != different {
			t.Fatal("direct SQL and service disagree", err)
		}
		input.ExpectedVersion = ref.Version + 1
	}
}

type noDiagnosticTraining struct{ t *testing.T }

func (d noDiagnosticTraining) Mine(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
	d.t.Error("diagnosis mined personal data")
	return nil, nil, api.ErrConflict
}
func (d noDiagnosticTraining) Synthesize(context.Context, wire.SynthesisRequest) (wire.Synthesis, error) {
	d.t.Error("diagnosis invoked the mutator")
	return wire.Synthesis{}, api.ErrConflict
}

func TestPostgresAgentSuiteDiagnosticOnly(t *testing.T) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, SignalThreshold: 1}); err != nil {
		t.Fatal(err)
	}
	run := outcome(t, db, a, a.sid, 1, true)
	if _, err := db.Exec("INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind) VALUES('waiting',$1,$2,1,$3,$4,'USER_REWIND')", a.user, a.agent, a.sid, run); err != nil {
		t.Fatal(err)
	}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("suite", &suiteReplay{})
	worker := pipeline.Worker{ID: "diagnosis", Store: s, Miner: noDiagnosticTraining{t}, Mutator: noDiagnosticTraining{t},
		Arena: arena.New(env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy))}
	for i, rows := range [][]wire.AgentSuiteCase{
		{{ID: "first", Prompt: "Document label for invoice", Answer: "verified"}},
		{{ID: "first", Prompt: "Document label for invoice", Answer: "verified"},
			{ID: "copy", Prompt: "DOCUMENT  LABEL for   invoice", Answer: "another answer", Priority: 5}},
	} {
		op := rows[len(rows)-1].ID
		ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, wire.AgentSuiteInput{OperationID: op, ExpectedVersion: i, Cases: rows})
		if err != nil || !ref.DiagnosticOnly {
			t.Fatal("expected diagnostic-only publication", err)
		}
		loaded, err := s.GetAgentSuite(ctx, a.scope, a.agent, ref.Version)
		if err != nil || !loaded.DiagnosticOnly || loaded.HasIndependentHoldout() {
			t.Fatal("lost diagnostic flag on reload", err)
		}
		refs, err := s.ListAgentSuites(ctx, a.scope, a.agent)
		if err != nil || len(refs) != ref.Version || !refs[0].DiagnosticOnly {
			t.Fatal("lost diagnostic flag in history", err)
		}
		var eligible bool
		if err := db.QueryRow("SELECT lamp_canary_suite_eligible($1,$2,$3)", a.user, a.agent, ref.Version).Scan(&eligible); err != nil || eligible {
			t.Fatal("fake holdout accepted by scheduler", err)
		}
		if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.EvolutionCycles != 0 {
			t.Fatal("scheduled a diagnostic-only suite", stats, err)
		}
		c, err := s.TriggerForSuite(ctx, a.scope, a.agent, op, ref.Version, ref.Digest)
		if err != nil || c.AgentSuite == nil || !c.AgentSuite.DiagnosticOnly || c.BusinessFeedbackCount != 0 {
			t.Fatal("wrong diagnostic projection", err)
		}
		if claimed, err := worker.RunOnce(ctx); err != nil || !claimed {
			t.Fatal("manual diagnostic", err)
		}
		var unconsumed bool
		if err := db.QueryRow("SELECT campaign_id IS NULL FROM friction_signals WHERE id='waiting'").Scan(&unconsumed); err != nil || !unconsumed {
			t.Fatal("diagnosis consumed personal evidence", err)
		}
		found := false
		all, err := s.List(ctx, a.scope, a.agent)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range all {
			if row.ID == c.ID {
				found = row.Status == wire.Rejected && row.Reason == "creator_suite_requires_two_distinct_conversations" && row.AgentSuite != nil && row.AgentSuite.DiagnosticOnly &&
					strings.Contains(row.Diagnosis, "passed 0 of") && len(row.Candidates) == 0 && row.Winner == 0
			}
		}
		if !found {
			t.Fatal("missing diagnostic", all)
		}
		if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
			t.Fatal("approved diagnostic", err)
		}
		if _, err := db.Exec("UPDATE evolution_campaigns SET status='CANARY_ACTIVE' WHERE id=$1", c.ID); err == nil {
			t.Fatal("bypassed diagnostic gate")
		}
	}
	// The same pending signal becomes eligible without replaying its run once
	// a new suite offers an independent follow-up. Both cases have the same
	// initial prompt, making this a check of the full conversation key.
	next := suiteInput()
	next.OperationID, next.ExpectedVersion = "with-followups", 2
	next.Cases[1].Prompt = next.Cases[0].Prompt
	next.Cases[0].Followups = []string{"What is the date?"}
	next.Cases[1].Followups = []string{"What is the amount?"}
	ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, next)
	if err != nil || ref.DiagnosticOnly || ref.Version != 3 {
		t.Fatal("distinct follow-ups were collapsed", err)
	}
	if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.EvolutionCycles != 1 {
		t.Fatal("retained signal did not start a new campaign", stats, err)
	}
	claim, err := s.Claim(ctx, "new-suite", time.Minute)
	if err != nil || claim == nil || claim.AgentSuite == nil || claim.AgentSuite.Digest != ref.Digest ||
		len(claim.Signals) != 1 || claim.Signals[0].ID != "waiting" || claim.Campaign.BusinessFeedbackCount != 0 {
		t.Fatal("retained personal evidence was lost or misattributed", err)
	}
}

func TestPostgresAgentSuitePublicationPinAndLeaseFence(t *testing.T) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	input := suiteInput()
	for _, other := range []api.Scope{{TenantID: "another", UserID: a.scope.UserID}, {TenantID: a.scope.TenantID, UserID: "i-am-not-owner"}} {
		if _, err := s.PublishAgentSuite(ctx, other, a.agent, input); !errors.Is(err, wire.ErrNotFound) {
			t.Fatal("foreign publish", err)
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
			if err != nil || v.Version != 1 || v.CaseCount != 2 || v.CreatedAt.IsZero() {
				t.Error("idempotent creation", v, err)
			}
		}()
	}
	wg.Wait()
	latest, err := s.GetAgentSuite(ctx, a.scope, a.agent, 0)
	if err != nil || latest.Validate() != nil || latest.Version != 1 {
		t.Fatal("latest", err)
	}
	for _, other := range []api.Scope{{TenantID: "another", UserID: a.scope.UserID}, {TenantID: a.scope.TenantID, UserID: "i-am-not-owner"}} {
		if _, err := s.GetAgentSuite(ctx, other, a.agent, 1); !errors.Is(err, wire.ErrNotFound) {
			t.Fatal("foreign read", err)
		}
		if _, err := s.ListAgentSuites(ctx, other, a.agent); !errors.Is(err, wire.ErrNotFound) {
			t.Fatal("foreign history", err)
		}
	}
	next := suiteInput()
	next.Cases[0].Correction = "Read the label carefully"
	if _, err := s.PublishAgentSuite(ctx, a.scope, a.agent, next); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mutated replay", err)
	}
	next.OperationID = "replace"
	if _, err := s.PublishAgentSuite(ctx, a.scope, a.agent, next); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale expected version", err)
	}
	if _, err := db.Exec("UPDATE evolution_agent_suites SET cases=cases"); err == nil {
		t.Fatal("immutable suite overwritten")
	}
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TriggerForSuite(ctx, a.scope, a.agent, "wrong-pin", 1, strings.Repeat("a", 64)); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale pin", err)
	}
	if rows, err := s.List(ctx, a.scope, a.agent); err != nil || len(rows) != 0 {
		t.Fatal("side effect from rejected trigger", err)
	}
	c, err := s.TriggerForSuite(ctx, a.scope, a.agent, "right-pin", 1, latest.Digest)
	if err != nil || c.AgentSuite == nil || c.AgentSuite.Digest != latest.Digest {
		t.Fatal("pin", err)
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET suite_version=NULL WHERE id=$1", c.ID); err == nil {
		t.Fatal("campaign detached from pinned suite")
	}
	old, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil || old == nil || old.AgentSuite == nil || old.AgentSuite.Validate() != nil || old.AgentSuite.Digest != latest.Digest {
		t.Fatal("claim", err)
	}
	next.ExpectedVersion = 1
	v2, err := s.PublishAgentSuite(ctx, a.scope, a.agent, next)
	if err != nil || v2.Version != 2 || v2.Digest == latest.Digest {
		t.Fatal("replacement", err)
	}
	if _, err := s.SaveProposals(ctx, *old, "stale", nil); !errors.Is(err, api.ErrConflict) {
		t.Fatal("worker survived replacement", err)
	}
	c, err = s.Trigger(ctx, a.scope, a.agent, "automatic-pin")
	if err != nil || c.AgentSuite == nil || c.AgentSuite.Digest != v2.Digest {
		t.Fatal("automatic pin", err)
	}
	retry, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
	if err != nil || retry.Digest != latest.Digest {
		t.Fatal("delayed retry", err)
	}
	current, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil || current == nil || current.Campaign.ID != c.ID || current.AgentSuite == nil || current.AgentSuite.Digest != v2.Digest {
		t.Fatal("delayed retry retired new campaign", err)
	}
	refs, err := s.ListAgentSuites(ctx, a.scope, a.agent)
	if err != nil || len(refs) != 2 || refs[0].Digest != v2.Digest || refs[1].Digest != latest.Digest {
		t.Fatal("history", err)
	}
	if old, err := s.GetAgentSuite(ctx, a.scope, a.agent, 1); err != nil || old.Cases[0].Correction != "" || old.Validate() != nil {
		t.Fatal("historical suite changed", err)
	}
}

// Keep the real gateway, harness, trial runner and graders, replacing only
// model I/O. The fixture answers independently of the sealed grading oracle.
type suiteReplay struct {
	browserReplay
	publishUnverified bool
}

func appendGuidance(t *testing.T, l *wire.Lease, hint string) wire.Proposal {
	t.Helper()
	var bp map[string]any
	if err := json.Unmarshal(l.Baseline, &bp); err != nil {
		t.Fatal(err)
	}
	bp["system_prompt"] = bp["system_prompt"].(string) + "\n\n" + hint
	raw, _ := json.Marshal(bp)
	diff, _ := json.Marshal(map[string]string{"prompt_append": hint})
	return wire.Proposal{Blueprint: raw, MutationDiff: diff}
}

func (m *suiteReplay) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	var text strings.Builder
	for _, msg := range req.Messages {
		for _, p := range msg.Parts {
			text.WriteString(p.Text)
		}
	}
	if !strings.Contains(text.String(), "Document label for") {
		return m.browserReplay.Stream(ctx, req, emit)
	}
	answer := "unchecked"
	if strings.Contains(text.String(), "Check inputs.") {
		answer = "verified"
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(25 * time.Millisecond):
	}
	if !m.publishUnverified && answer == "unchecked" && len(req.Tools) == 1 && req.Tools[0].Name == "suppress_proactive_output" {
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "silent", Name: "suppress_proactive_output", Arguments: `{"reason":"unverified"}`}},
			Usage: &providers.Usage{InputTokens: 30, OutputTokens: 5, TotalTokens: 35}, FinishReason: "tool_calls"})
	}
	return emit(providers.ChatDelta{Text: answer, Usage: &providers.Usage{InputTokens: 30, OutputTokens: 5, TotalTokens: 35}, FinishReason: "stop"})
}

func TestPostgresAgentSuiteOnlyRealArenaAndApproval(t *testing.T) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	first, err := s.PublishAgentSuite(ctx, a.scope, a.agent, suiteInput())
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.TriggerForSuite(ctx, a.scope, a.agent, "test", 1, first.Digest)
	if err != nil || first.DiagnosticOnly || c.AgentSuite == nil || c.AgentSuite.DiagnosticOnly {
		t.Fatal("eligible suite did not reach admission", err)
	}
	completeAgentSuiteForApproval(t, db, s, a, c)
	live, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve")
	if err != nil || live.Status != wire.CanaryActive {
		t.Fatal("approval", err, live.Status)
	}
	next := suiteInput()
	next.OperationID, next.ExpectedVersion = "v2", 1
	if _, err := s.PublishAgentSuite(ctx, a.scope, a.agent, next); err != nil {
		t.Fatal(err)
	}
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack {
		t.Fatal("new suite did not revoke canary", err)
	}
}

func completeAgentSuiteForApproval(t *testing.T, db *sql.DB, s *Postgres, a fundedAgent, c wire.Campaign) wire.Campaign {
	t.Helper()
	ctx := t.Context()
	l, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil || l == nil || l.AgentSuite == nil || l.Campaign.ID != c.ID || l.Campaign.BusinessFeedbackCount != c.BusinessFeedbackCount ||
		l.Campaign.FeedbackGate != c.FeedbackGate || len(l.Cases) > 0 || len(l.Signals) > 0 {
		t.Fatal("suite-only admission", err)
	}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("suite", &suiteReplay{publishUnverified: c.FeedbackGate&wire.RequireIncorrectBriefing != 0})
	engine := arena.New(env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy))
	l.Campaign.TrainingPartition = arena.ConversationPartition
	q := wire.ArenaRequest{CampaignID: c.ID, AgentID: a.agent, Owner: a.scope, BaselineVersion: c.BaselineVersion, Baseline: l.Baseline, Policy: c.Policy, AgentSuite: l.AgentSuite, TrainingPartition: l.Campaign.TrainingPartition}
	q.FeedbackGate = l.Campaign.FeedbackGate
	failures, err := engine.TrainingFailures(ctx, q)
	if err != nil || len(failures) != 1 || strings.Contains(string(failures[0]), "verified") {
		t.Fatal("baseline diagnostics", err, len(failures))
	}
	if _, err := s.SaveProposals(ctx, *l, "skip", nil); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("committed an incomplete proposal batch", err)
	}
	var marked bool
	if err := db.QueryRow("SELECT policy ? '_training_partition' FROM evolution_campaigns WHERE id=$1", c.ID).Scan(&marked); err != nil || marked {
		t.Fatal("failed batch persisted a partition", err)
	}
	candidates, err := s.SaveProposals(ctx, *l, "Use label policy", []wire.Proposal{appendGuidance(t, l, "Check formatting."), appendGuidance(t, l, "Check inputs.")})
	if err != nil || len(candidates) != 2 || candidates[0].Version != 2 || candidates[1].Version != 3 {
		t.Fatal("proposals", err)
	}
	q.Candidate, q.CandidateVersion = candidates[0].Blueprint, candidates[0].Version
	rejected, err := engine.Evaluate(ctx, q)
	if err != nil || rejected.Verdict != wire.Rejected {
		t.Fatal("unimproved alternate", err, rejected.Reason)
	}
	if c.FeedbackGate&wire.RequireBriefingRepair != 0 {
		// The rejected sibling will inform the replacement worker's next
		// generation. Its missing repair cannot be relabelled as a success.
		var forged []byte
		if err := db.QueryRowContext(ctx, "SELECT $1::jsonb #- '{agent_suite,unrepaired}'", string(rejected.Evidence)).Scan(&forged); err != nil {
			t.Fatal(err)
		}
		fake := rejected
		fake.Evidence = forged
		if err := s.Score(ctx, *l, 2, fake); !errors.Is(err, api.ErrConflict) {
			t.Fatal("accepted a rejection with a forged repair measurement", err)
		}
	}
	if err := s.Score(ctx, *l, 2, rejected); err != nil {
		t.Fatal("first sample", err)
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	// Simulate losing the process with the first score committed. A fresh
	// worker must never generate a different control arm for a sibling.
	old := *l
	s = NewPostgres(db)
	l, err = s.Claim(ctx, "replacement", time.Minute)
	if err != nil || l == nil || l.Epoch <= old.Epoch || l.Campaign.ID != c.ID || l.Campaign.TrainingPartition != "conversation-v1" || l.Campaign.BusinessFeedbackCount != c.BusinessFeedbackCount ||
		l.Campaign.FeedbackGate != c.FeedbackGate || len(l.Campaign.Candidates) != 2 || l.Campaign.Candidates[0].Score == nil {
		t.Fatal("lost persisted generation", err)
	}
	if raw, _ := json.Marshal(l.Campaign.Policy); strings.Contains(string(raw), "training_partition") {
		t.Fatal("private checkpoint became part of the public policy")
	}
	engine = arena.New(env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy))
	q = wire.ArenaRequest{CampaignID: c.ID, AgentID: a.agent, Owner: l.Owner, BaselineVersion: c.BaselineVersion, Baseline: l.Baseline, Policy: c.Policy, AgentSuite: l.AgentSuite, Cases: l.Cases, TrainingPartition: l.Campaign.TrainingPartition}
	q.FeedbackGate = l.Campaign.FeedbackGate
	if err := engine.RestoreBaseline(ctx, &q, l.Campaign.Candidates); err != nil || len(q.BaselineProof) == 0 {
		t.Fatal("missing recovered baseline", err)
	}
	q.Candidate, q.CandidateVersion = l.Campaign.Candidates[1].Blueprint, l.Campaign.Candidates[1].Version
	card, err := engine.Evaluate(ctx, q)
	if err != nil || card.Verdict != wire.Passed {
		t.Fatal("evaluation", err, card.Reason)
	}
	if err := s.Score(ctx, old, 3, card); !errors.Is(err, api.ErrConflict) {
		t.Fatal("expired worker scored a sibling", err)
	}
	fake := card
	fake.Evidence = nil
	if err := s.Score(ctx, *l, 3, fake); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted aggregate result without proof", err)
	}
	if err := s.Score(ctx, *l, 3, card); err != nil {
		t.Fatal("score", err)
	}
	if err := s.Score(ctx, *l, 3, card); err != nil {
		t.Fatal("idempotent score retry", err)
	}
	pending, err := s.Complete(ctx, *l, 3)
	if err != nil || pending.Status != wire.PendingApproval || pending.BusinessFeedbackCount != c.BusinessFeedbackCount {
		t.Fatal("completion", err, pending.Status)
	}
	return pending
}

func TestPostgresPersonalHoldoutBindsOracleAndPartition(t *testing.T) {
	t.Run("with holdout", func(t *testing.T) { checkPersonalScoreBinding(t, true) })
	t.Run("small set", func(t *testing.T) { checkPersonalScoreBinding(t, false) })
}

func checkPersonalScoreBinding(t *testing.T, withHoldout bool) {
	t.Helper()
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000, MinCanaryRuns: 1, CanaryTrafficPct: 50}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
		t.Fatal(err)
	}
	c, err := s.Trigger(ctx, a.scope, a.agent, "personal-holdout")
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.Claim(ctx, "worker", time.Minute)
	if err != nil || l == nil || l.AgentSuite != nil {
		t.Fatal("personal claim", err)
	}
	l.Campaign.TrainingPartition = arena.ConversationPartition
	input := suiteInput()
	if withHoldout {
		for _, id := range []string{"receipt", "summary"} {
			input.Cases = append(input.Cases, wire.AgentSuiteCase{ID: id, Prompt: "Document label for " + id, Answer: "verified"})
		}
	}
	dataset, err := input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := dataset.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveEvidence(ctx, *l, rows); err != nil {
		t.Fatal(err)
	}
	cs, err := s.SaveProposals(ctx, *l, "Check labels", []wire.Proposal{appendGuidance(t, l, "Check inputs."), appendGuidance(t, l, "Check formatting.")})
	if err != nil || len(cs) != 2 || cs[0].Version != 2 || cs[1].Version != 3 {
		t.Fatal("proposals", err)
	}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.Trial = env.Trial.WithChatFixture("suite", &suiteReplay{})
	engine := arena.New(env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy))
	q := wire.ArenaRequest{CampaignID: c.ID, AgentID: a.agent, Owner: a.scope, BaselineVersion: c.BaselineVersion, Baseline: l.Baseline, Policy: c.Policy,
		TrainingPartition: l.Campaign.TrainingPartition, Cases: rows, CandidateVersion: 2, Candidate: cs[0].Blueprint}
	card, err := engine.Evaluate(ctx, q)
	if err != nil || card.Verdict != wire.Passed {
		t.Fatal("evaluation", err, card.Reason)
	}
	if err := s.Score(ctx, *l, 2, card); err != nil {
		t.Fatal("score", err)
	}
	if err := s.Score(ctx, *l, 3, card); !errors.Is(err, api.ErrConflict) {
		t.Fatal("another candidate reused a passing receipt", err)
	}
	q.CandidateVersion, q.Candidate = 3, cs[1].Blueprint
	failed, err := engine.Evaluate(ctx, q)
	if err != nil || failed.Verdict != wire.Rejected {
		t.Fatal("unimproved control", err, failed.Reason)
	}
	if err := s.Score(ctx, *l, 3, failed); err != nil {
		t.Fatal("negative score", err)
	}
	if _, err := s.Complete(ctx, *l, 2); err != nil {
		t.Fatal("complete", err)
	}
	// Keep the score, IDs and all aggregate counters. A single edited
	// oracle in the durable dataset must block a later approval.
	if _, err := db.Exec(`UPDATE evolution_campaigns SET harvested_cases=jsonb_set(harvested_cases,'{1,expected,answer}','"substitution"') WHERE id=$1`, c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("approved a substituted personal case", err)
	}
	body, _ := json.Marshal(rows)
	if _, err := db.Exec("UPDATE evolution_campaigns SET harvested_cases=$2 WHERE id=$1", c.ID, string(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil {
		t.Fatal("valid proof", err)
	}
	trial, err := s.Decide(ctx, a.scope, a.agent, c.ID, "start-trial")
	if err != nil || trial.Trial == nil {
		t.Fatal("trial", err)
	}
	outcome(t, db, a, trial.Trial.BaselineSessionID, 1, false)
	outcome(t, db, a, trial.Trial.CandidateSessionID, 2, false)
	// Changing the split after approval must not grandfather an old score
	// into promotion, even when no holdout was required for this small set.
	if _, err := db.Exec(`UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_training_partition}','"unknown"') WHERE id=$1`, c.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("watch", err, n)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(all) != 1 || all[0].Status != wire.RolledBack || all[0].Reason != "promotion evidence could not be verified" {
		t.Fatal("promoted a stale personal trial", err)
	}
}
