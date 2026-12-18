package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

// The final response never changes. The first generation repairs turn one.
// A replacement worker must diagnose turn two from the same baseline.
type stagedChat struct {
	browserReplay
	starts [3]atomic.Int32
}

func (m *stagedChat) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	var body strings.Builder
	for _, msg := range q.Messages {
		for _, p := range msg.Parts {
			body.WriteString(p.Text)
		}
	}
	text := body.String()
	if !strings.Contains(text, "Review document ") {
		return m.browserReplay.Stream(ctx, q, emit)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(15 * time.Millisecond):
	}
	generation := 0
	if strings.Contains(text, "Use first step.") {
		generation = 1
	}
	if strings.Contains(text, "Use both steps.") {
		generation = 2
	}
	answer := "unresolved-response"
	switch {
	case strings.Contains(text, "Finalize the review."):
		answer = "sealed-final"
	case strings.Contains(text, "Confirm the intermediate state."):
		if generation == 2 {
			answer = "sealed-second"
		}
	default:
		if strings.Contains(text, "sealed-") {
			return errors.New("oracle reached first turn")
		}
		m.starts[generation].Add(1)
		if generation >= 1 {
			answer = "sealed-first"
		}
	}
	return emit(providers.ChatDelta{Text: answer, Usage: &providers.Usage{InputTokens: 30, OutputTokens: 5, TotalTokens: 35}, FinishReason: "stop"})
}

type stagedArchitect struct {
	providers.Loopback
	t     *testing.T
	calls int
}

func (m *stagedArchitect) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	m.calls++
	raw := q.Messages[1].Parts[0].Text
	var request struct {
		Generation int                     `json:"generation"`
		Iteration  []wire.TrainingFeedback `json:"iteration"`
	}
	if json.Unmarshal([]byte(raw), &request) != nil || request.Generation != m.calls || strings.Count(raw, "Review document ") != 1 ||
		!strings.Contains(raw, "Turn 1 failed 3/3") || !strings.Contains(raw, "Turn 2 failed 3/3") ||
		strings.Contains(raw, "sealed-") || strings.Contains(raw, "unresolved-response") || strings.Contains(raw, "suite-") || strings.Contains(raw, "turn_checks") {
		m.t.Fatal("missing training diagnosis or leaked intermediate contents")
	}
	response := `{"diagnosis":"Review the first step.","proposals":[{"prompt_append":"Use first step."},{"sandbox_policy":"PERSONAL_COMPUTER"}]}`
	if m.calls == 2 {
		if len(request.Iteration) != 2 || request.Iteration[0].Measurement == nil || len(request.Iteration[0].Measurement.Samples) != 1 {
			m.t.Fatal("missing durable iteration measurement")
		}
		item := request.Iteration[0].Measurement.Samples[0]
		if item.Index != 1 || item.Before != 3 || item.After != 3 || len(item.TurnFailures) != 2 || item.TurnFailures[1] != [2]int{3, 0} || item.TurnFailures[2] != [2]int{3, 3} {
			m.t.Fatal("lost partial progress or reported the wrong turn")
		}
		response = `{"diagnosis":"Also review the second step.","proposals":[{"prompt_append":"Use both steps."},{"prompt_append":"Use first step."}]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: response}}}, FinishReason: "stop"}, nil
}

func TestPostgresIntermediateTurnRecoveryAndPromotion(t *testing.T) {
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgent(t, db)
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxGenerations: 2, MaxTokenGrowthPct: 100, MaxLatencyGrowthPct: 1000, MaxPromptGrowthPct: 25, MinCanaryRuns: 1, CanaryTrafficPct: 50}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	input := wire.AgentSuiteInput{OperationID: "turns"}
	for _, doc := range []string{"invoice", "report"} {
		input.Cases = append(input.Cases, wire.AgentSuiteCase{ID: doc, Prompt: "Review document " + doc, Followups: []string{"Confirm the intermediate state.", "Finalize the review."},
			TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Answer: "sealed-first"}, {Turn: 2, Answer: "sealed-second"}}, Answer: "sealed-final", MaxSteps: 3})
	}
	ref, err := s.PublishAgentSuite(ctx, a.scope, a.agent, input)
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.TriggerForSuite(ctx, a.scope, a.agent, "multi-turn", ref.Version, ref.Digest)
	if err != nil {
		t.Fatal(err)
	}
	env, err := evalhost.OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	chat := &stagedChat{}
	env.Trial = env.Trial.WithChatFixture("stages", chat)
	driver := env.ArenaDrivers(registry.NewPostgres(db), skillbundle.NewMemory(), s.GetPolicy)
	arch := &stagedArchitect{t: t}
	worker := pipeline.Worker{ID: "first", Store: lostFixtureScore{s}, Miner: noDiagnosticTraining{t}, Mutator: mutator.Service{Resolve: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.EvolutionArchitect {
			return nil, api.ErrForbidden
		}
		return arch, nil
	}}, Arena: arena.New(driver)}
	if claimed, err := worker.RunOnce(ctx); !claimed || !errors.Is(err, lostFixtureReply) {
		t.Fatal("first worker", err)
	}
	if _, err := db.Exec("UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	worker.ID, worker.Store, worker.Arena = "replacement", NewPostgres(db), arena.New(driver)
	if claimed, err := worker.RunOnce(ctx); !claimed || err != nil {
		t.Fatal("second worker", err)
	}
	all, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(all) != 1 || len(all[0].Candidates) != 4 {
		t.Fatal("lost campaign", err)
	}
	c = all[0]
	first, second := c.Candidates[0].Score, c.Candidates[2].Score
	if first == nil || second == nil || first.Verdict != wire.Rejected || !strings.Contains(first.Reason, "required intermediate answers not matched") ||
		second.Verdict != wire.Passed || c.Winner != 3 || c.Status != wire.PendingApproval || arch.calls != 2 || c.Candidates[3].Version != 0 {
		t.Fatal("wrong winner or recovery", c.Status, c.Winner, arch.calls)
	}
	for i := range chat.starts {
		if count := chat.starts[i].Load(); count != 6 {
			t.Fatal("incomplete or repeated evaluation", i, count)
		}
	}
	raw, _ := json.Marshal(c)
	if strings.Contains(string(raw), "sealed-") || strings.Contains(string(raw), "unresolved-response") {
		t.Fatal("public campaign view includes private trial content")
	}
	checkRequiredProofAtRollout(t, db, s, a, c, "turn_checks")
}
