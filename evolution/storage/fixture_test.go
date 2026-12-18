package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

// Every revision gives the same correct final answer. Only the final
// candidate calls the right tool and receives the private replay result.
type fixtureChat struct {
	browserReplay
	baseline, misses, matches atomic.Int32
}

func (m *fixtureChat) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	var text strings.Builder
	for _, msg := range req.Messages {
		for _, p := range msg.Parts {
			text.WriteString(p.Text)
		}
	}
	body := text.String()
	if !strings.Contains(body, "Document label for") {
		return m.browserReplay.Stream(ctx, req, emit)
	}
	if len(req.Tools) != 1 || req.Tools[0].Name != "order_lookup" || strings.Contains(body, "REPORT_SIGNING") || strings.Contains(body, "reports.example") {
		return errors.New("unexpected replay catalog")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(25 * time.Millisecond):
	}
	usage := &providers.Usage{InputTokens: 30, OutputTokens: 5, TotalTokens: 35}
	wrong, right := strings.Contains(body, "Check sample."), strings.Contains(body, "Check input.")
	last := req.Messages[len(req.Messages)-1]
	switch {
	case last.Role == api.Tool:
		if right && strings.Contains(body, "private-receipt") {
			m.matches.Add(1)
		} else if wrong && strings.Contains(body, "no_matching_fixture") && !strings.Contains(body, "private-receipt") {
			m.misses.Add(1)
		} else {
			return errors.New("unexpected replay result")
		}
	case strings.Contains(body, "private-receipt") || strings.Contains(body, "private-id") || strings.Contains(body, "verified"):
		return errors.New("fixture leaked to model before invocation")
	case wrong || right:
		args := `{"id":"sample"}`
		if right {
			args = `{"id":"private-id"}`
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "lookup", Name: "order_lookup", Arguments: args}}, Usage: usage, FinishReason: "tool_calls"})
	default:
		m.baseline.Add(1)
	}
	return emit(providers.ChatDelta{Text: "verified", Usage: usage, FinishReason: "stop"})
}

type fixtureArchitect struct {
	t     *testing.T
	calls int
}

func (a *fixtureArchitect) Synthesize(_ context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
	a.calls++
	raw, _ := json.Marshal(q)
	if a.calls != 1 || len(q.Inputs) != 1 || !strings.Contains(string(q.Inputs[0]), "tool calls mismatched in 3/3") || strings.Contains(string(raw), "private-id") || strings.Contains(string(raw), "private-receipt") || strings.Contains(string(raw), "verified") || strings.Contains(string(raw), "_training_id") {
		a.t.Fatal("unexpected diagnostic or private suite material in synthesis")
	}
	l := &wire.Lease{Baseline: q.Baseline}
	return wire.Synthesis{Diagnosis: "Use published tools", Proposals: []wire.Proposal{appendGuidance(a.t, l, "Check sample."), appendGuidance(a.t, l, "Check input.")}}, nil
}

type lostFixtureScore struct{ *Postgres }

var lostFixtureReply = errors.New("lost acknowledgement after score")

func (s lostFixtureScore) Score(ctx context.Context, l wire.Lease, v int, card wire.Scorecard) error {
	if err := s.Postgres.Score(ctx, l, v, card); err != nil {
		return err
	}
	return lostFixtureReply
}

func toolFixtureEnvironment(t *testing.T, mode string) (*evalhost.EvalEnvironment, wire.ToolReplayPolicy) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "trial.yaml")
	config := `listen: "127.0.0.1:8080"
storage: {driver: memory}
durable: {tool_continuation_mode: ` + mode + `}
providers:
  endpoints:
    offline: {protocol: loopback, model: fixture, timeout: 15s, max_concurrency: 4}
    calls: {protocol: scripted-loopback, model: scripted, timeout: 15s, max_concurrency: 4}
  routes:
    dot.chat: [offline]
    dot.compactor: [offline]
    dot.realtime: [calls]
    subagent.worker: [offline]
    eval.judge: [offline]
    security.verifier: [offline]
`
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	env, err := evalhost.OpenEvalEnvironment(t.Context(), path, "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { env.Close() })
	policy, err := wire.ToolReplayForMode(env.ToolContinuationMode())
	if err != nil || env.ToolContinuationMode() != mode {
		t.Fatal("wrong deployment mode", err)
	}
	return env, policy
}

func TestPostgresToolFixtureRecoveryAndApproval(t *testing.T) {
	for _, scenario := range []string{"same-mode", "changed-at-takeover", "legacy-unmarked", "relabeled-at-takeover", "changed-during-canary", "missing-during-canary", "undeclared"} {
		t.Run(scenario, func(t *testing.T) { checkToolReplayCampaign(t, scenario) })
	}
}

func orderFixtureTools() []api.RemoteToolSpec {
	return []api.RemoteToolSpec{{Type: api.RemoteHTTP, Name: "order_lookup", Description: "Lookup an order",
		EndpointURL: "https://reports.example/orders", SigningSecret: "REPORT_SIGNING", SideEffectClass: api.ReadOnly,
		ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`)}}
}

func TestPostgresToolRestraintPinsReplay(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tools []api.RemoteToolSpec
	}{
		{"empty-catalog", []api.RemoteToolSpec{}},
		{"declared-tool", orderFixtureTools()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db := t.Context(), privateDatabase(t)
			s, a := NewPostgres(db), seedAgentWithTools(t, db, tc.tools)
			p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}
			if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, p); err != nil {
				t.Fatal(err)
			}
			input := suiteInput()
			input.Cases[1].ExpectNoToolCalls = true
			ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
			if len(tc.tools) == 0 {
				if !errors.Is(err, api.ErrInvalid) {
					t.Fatal("published a meaningless restraint test without any tools", err)
				}
				return
			}
			if err != nil {
				t.Fatal("publish restraint", err)
			}
			suite, err := s.GetAgentSuite(ctx, a.scope, a.agent, ref.Version)
			if err != nil || suite.Digest != ref.Digest || !suite.HasToolFixtures() || !suite.Cases[1].ExpectNoToolCalls || suite.Cases[1].ToolCalls != nil {
				t.Fatal("lost restraint in immutable suite", err)
			}
			c, err := s.TriggerForSuite(ctx, a.scope, a.agent, "restraint", ref.Version, ref.Digest)
			if err != nil {
				t.Fatal(err)
			}
			l, err := s.Claim(ctx, "worker", time.Minute)
			if err != nil || l == nil || l.Campaign.ID != c.ID {
				t.Fatal("claim restraint", err)
			}
			l.Campaign.TrainingPartition = arena.ConversationPartition
			ps := []wire.Proposal{appendGuidance(t, l, "Check formatting."), appendGuidance(t, l, "Check inputs.")}
			if _, err := s.SaveProposals(ctx, *l, "Respect tool boundaries", ps); !errors.Is(err, errToolReplayUnavailable) {
				t.Fatal("saved restraint proposals without a replay environment", err)
			}
			l.Campaign.ToolReplayPolicy = wire.ToolReplayDisabled
			s = s.WithToolReplayPolicy(l.Campaign.ToolReplayPolicy)
			cs, err := s.SaveProposals(ctx, *l, "Respect tool boundaries", ps)
			if err != nil || len(cs) != 2 || cs[0].Version == 0 {
				t.Fatal("failed to bind replay policy for restraint-only suite", err)
			}
			if err := s.Score(ctx, *l, cs[0].Version, wire.Scorecard{Verdict: wire.Rejected}); !errors.Is(err, api.ErrConflict) {
				t.Fatal("saved unverified rejection for a restraint trial", err)
			}
			if _, err := db.ExecContext(ctx, "UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID); err != nil {
				t.Fatal(err)
			}
			next, err := NewPostgres(db).Claim(ctx, "replacement", time.Minute)
			if err != nil || next == nil || next.Campaign.ToolReplayPolicy != wire.ToolReplayDisabled || !next.AgentSuite.HasToolFixtures() {
				t.Fatal("replacement lost the replay policy for a restraint trial", err)
			}
		})
	}
}

func checkToolReplayCampaign(t *testing.T, scenario string) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgentWithTools(t, db, orderFixtureTools())
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000, MinCanaryRuns: 1, CanaryTrafficPct: 50}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	input := suiteInput()
	for i := range input.Cases {
		input.Cases[i].ToolCalls = []wire.AgentToolFixture{{Turn: 1, Name: "order_lookup", Arguments: `{ "id" : "private-id" }`, Result: `{"state":"private-receipt","n":9007199254740993}`}}
	}
	input.Cases[1].ToolCalls[0].Name = "unknown"
	if _, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("unpublished tool accepted", err)
	}
	input.Cases[1].ToolCalls[0].Name = "order_lookup"
	ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := s.GetAgentSuite(ctx, a.scope, a.agent, ref.Version)
	if err != nil || loaded.Digest != ref.Digest || len(loaded.Cases[0].ToolCalls) != 1 || loaded.Cases[0].ToolCalls[0] != input.Cases[0].ToolCalls[0] {
		t.Fatal("fixture strings changed on storage round trip", err)
	}
	c, err := s.TriggerForSuite(ctx, a.scope, a.agent, "test", ref.Version, ref.Digest)
	if err != nil {
		t.Fatal(err)
	}
	mode := "disabled"
	if scenario == "changed-during-canary" {
		mode = "checkpoint"
	}
	env, replayPolicy := toolFixtureEnvironment(t, mode)
	s = s.WithToolReplayPolicy(replayPolicy)
	model := &fixtureChat{}
	env.Trial = env.Trial.WithChatFixture("fixture", model)
	driver := env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy)
	architect := &fixtureArchitect{t: t}
	worker := pipeline.Worker{ID: "first", Store: lostFixtureScore{s}, ToolReplayPolicy: replayPolicy, Miner: noDiagnosticTraining{t}, Mutator: architect, Arena: arena.New(driver)}
	if scenario == "undeclared" {
		worker.ToolReplayPolicy = ""
		worker.Store = s.WithToolReplayPolicy("")
		if claimed, _ := worker.RunOnce(ctx); !claimed {
			t.Fatal("unconfigured campaign was not claimed")
		}
		rows, err := s.List(ctx, a.scope, a.agent)
		if err != nil || len(rows) != 1 || rows[0].Status != wire.Failed || rows[0].Reason != "tool_replay_not_configured" || architect.calls != 0 || model.baseline.Load() != 0 {
			t.Fatal("unconfigured worker evaluated a tool suite", err)
		}
		return
	}
	if claimed, err := worker.RunOnce(ctx); !claimed || !errors.Is(err, lostFixtureReply) {
		t.Fatal("first worker", err, model.baseline.Load(), model.misses.Load())
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	var pin string
	if err := db.QueryRowContext(ctx, `SELECT policy->>'_tool_replay_policy' FROM evolution_campaigns WHERE id=$1`, c.ID).Scan(&pin); err != nil || pin != string(replayPolicy) {
		t.Fatal("first generation missing replay policy", err)
	}
	if scenario == "legacy-unmarked" {
		if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET policy=policy-'_tool_replay_policy' WHERE id=$1`, c.ID); err != nil {
			t.Fatal(err)
		}
	}
	if scenario == "changed-at-takeover" || scenario == "relabeled-at-takeover" {
		mode = "checkpoint"
	}
	replacement, current := toolFixtureEnvironment(t, mode)
	if scenario == "relabeled-at-takeover" {
		// Even a rewritten marker cannot make an old candidate's failed
		// trials valid baseline measurements for a new deployment.
		if _, err := db.ExecContext(ctx, `UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_tool_replay_policy}',to_jsonb($2::text)) WHERE id=$1`, c.ID, current); err != nil {
			t.Fatal(err)
		}
	}
	replacement.Trial = replacement.Trial.WithChatFixture("fixture", model)
	repo := NewPostgres(db).WithToolReplayPolicy(current)
	driver = replacement.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), repo.GetPolicy)
	worker.ID, worker.Store, worker.Arena, worker.ToolReplayPolicy = "replacement", repo, arena.New(driver), current
	if current != replayPolicy || scenario == "legacy-unmarked" {
		if claimed, err := worker.RunOnce(ctx); !claimed || !errors.Is(err, api.ErrConflict) {
			t.Fatal("incompatible takeover accepted", err)
		}
		rows, err := s.List(ctx, a.scope, a.agent)
		reason := "tool_replay_policy_changed"
		if scenario == "relabeled-at-takeover" {
			reason = "invalid_agent_suite_baseline"
		}
		if err != nil || len(rows) != 1 || rows[0].Status != wire.Failed || rows[0].Reason != reason ||
			architect.calls != 1 || model.baseline.Load() != 6 || model.misses.Load() != 6 || model.matches.Load() != 0 {
			t.Fatal("old evidence used for synthesis or assessment", err)
		}
		return
	}
	if claimed, err := worker.RunOnce(ctx); !claimed || err != nil {
		t.Fatal("replacement", err)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(all) != 1 || len(all[0].Candidates) != 2 {
		t.Fatal("campaign missing", err)
	}
	c = all[0]
	miss, match := c.Candidates[0].Score, c.Candidates[1].Score
	if miss == nil || match == nil {
		t.Fatal("lost candidate score")
	}
	if c.Status != wire.PendingApproval || c.Winner != 3 || miss.Verdict != wire.Rejected || match.Verdict != wire.Passed ||
		miss.TokenDeltaPct <= 0 || match.TokenDeltaPct <= 0 || !strings.Contains(miss.Reason, "required tool calls not matched") ||
		architect.calls != 1 || model.baseline.Load() != 6 || model.misses.Load() != 6 || model.matches.Load() != 6 {
		t.Fatal("unexpected decision", c.Status, c.Winner, miss.Reason, match.Reason, model.baseline.Load(), model.misses.Load(), model.matches.Load())
	}
	raw, _ := json.Marshal(c)
	if strings.Contains(string(raw), "private-receipt") || strings.Contains(string(raw), "private-id") || strings.Contains(string(raw), "verified") {
		t.Fatal("fixture or oracle leaked to campaign view")
	}
	other := wire.ToolReplayCheckpoint
	if current == other {
		other = wire.ToolReplayDisabled
	}
	if scenario == "missing-during-canary" {
		other = ""
	}
	drift := s.WithToolReplayPolicy(other)
	if _, err := drift.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("approved measurements from an incompatible deployment", err)
	}
	if scenario == "changed-during-canary" || scenario == "missing-during-canary" {
		if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil {
			t.Fatal(err)
		}
		if _, err := drift.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrConflict) {
			t.Fatal("opened trial from incompatible deployment", err)
		}
		if n, err := drift.Watch(ctx); n != 1 || err != nil {
			t.Fatal("incompatible canary remained active", n, err)
		}
		rows, err := drift.List(ctx, a.scope, a.agent)
		if err != nil || len(rows) != 1 || rows[0].Status != wire.RolledBack || rows[0].Reason != "tool replay policy changed during rollout" {
			t.Fatal("missing drift rollback", err)
		}
		return
	}
	checkRequiredProofAtRollout(t, db, s, a, c, "fixture_calls")
}

func checkRequiredProofAtRollout(t *testing.T, db *sql.DB, s *Postgres, a fundedAgent, c wire.Campaign, field string) {
	t.Helper()
	ctx := t.Context()
	var original []byte
	if err := db.QueryRow("SELECT scorecard FROM evolution_candidates WHERE campaign_id=$1 AND candidate_version=$2", c.ID, c.Winner).Scan(&original); err != nil {
		t.Fatal(err)
	}
	eraseProof := func() {
		t.Helper()
		if _, err := db.Exec(`UPDATE evolution_candidates SET scorecard=scorecard #- ARRAY['evidence','holdout','candidate',$3::text] WHERE campaign_id=$1 AND candidate_version=$2`, c.ID, c.Winner, field); err != nil {
			t.Fatal(err)
		}
	}
	eraseProof()
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("approved without holdout proof", field, err)
	}
	if _, err := db.Exec("UPDATE evolution_candidates SET scorecard=$2 WHERE campaign_id=$1 AND candidate_version=$3", c.ID, string(original), c.Winner); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "approve"); err != nil {
		t.Fatal("valid promotion blocked", err)
	}
	active, err := s.Decide(ctx, a.scope, a.agent, c.ID, "start-trial")
	if err != nil || active.Trial == nil {
		t.Fatal("trial", err)
	}
	outcome(t, db, a, active.Trial.BaselineSessionID, c.BaselineVersion, false)
	outcome(t, db, a, active.Trial.CandidateSessionID, c.Winner, false)
	eraseProof()
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("promotion check", n, err)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(all) != 1 || all[0].Status != wire.RolledBack || all[0].Reason != "promotion evidence could not be verified" {
		t.Fatal("promoted without holdout proof", field, err)
	}
}
