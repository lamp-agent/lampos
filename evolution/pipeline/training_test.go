package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

type trainingJudge struct {
	judgeFunc
	failures func(wire.ArenaRequest) []json.RawMessage
	restore  func(*wire.ArenaRequest, []wire.Candidate) error
}

func (a trainingJudge) RestoreBaseline(_ context.Context, q *wire.ArenaRequest, cs []wire.Candidate) error {
	return a.restore(q, cs)
}

func (a trainingJudge) TrainingFailures(_ context.Context, q wire.ArenaRequest) ([]json.RawMessage, error) {
	return a.failures(q), nil
}

func TestSuiteWithoutPersonalEpisodesRequiresHoldoutAndReusesSavedProposals(t *testing.T) {
	t.Run("same worker", func(t *testing.T) { runSuiteCampaign(t, 0) })
	t.Run("lease takeover", func(t *testing.T) { runSuiteCampaign(t, 1) })
}

func runSuiteCampaign(t *testing.T, interrupt int) {
	suite := normalizedSuite(t, []wire.AgentSuiteCase{
		{ID: "private-id", Prompt: "Title?", Answer: "private-label"},
		{ID: "private-holdout", Prompt: "private-question", Answer: "private-answer"},
	})
	ck := &checkpointStore{lease: wire.Lease{
		Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Baseline: json.RawMessage(`{"version":1}`),
		Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1, AgentSuite: &suite.AgentSuiteRef,
			Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}},
		AgentSuite: suite,
	}, interruptAtScore: interrupt}
	measured, mutated, restored := 0, 0, 0
	w := Worker{ID: "first", Store: ck,
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
			t.Fatal("suite-only campaign tried to mine personal data")
			return nil, nil, nil
		}),
		Mutator: mutateFunc(func(_ context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
			mutated++
			raw, _ := json.Marshal(q)
			if len(q.Inputs) != 1 || !strings.Contains(string(raw), "Title?") || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "_training_id") {
				t.Fatal("missing training observation or exposed a private field")
			}
			return wire.Synthesis{Proposals: []wire.Proposal{
				{Blueprint: json.RawMessage(`{"system_prompt":"A"}`)},
				{Blueprint: json.RawMessage(`{"system_prompt":"B"}`)},
			}}, nil
		}),
		Arena: trainingJudge{
			restore: func(q *wire.ArenaRequest, cs []wire.Candidate) error {
				if q.AgentSuite != suite || q.CandidateVersion != 0 || len(cs) != 2 || cs[0].Score == nil || cs[1].Score != nil {
					t.Fatal("baseline restore missing scoped durable evidence")
				}
				restored++
				q.BaselineProof = json.RawMessage(`"private-control"`)
				return nil
			},
			failures: func(q wire.ArenaRequest) []json.RawMessage {
				measured++
				if q.AgentSuite != suite || q.CandidateVersion != 0 || q.Candidate != nil || len(q.Cases) != 0 {
					t.Fatal("wrong baseline scope")
				}
				return []json.RawMessage{json.RawMessage(`{"_training_id":"private-join","prompt":"Title?","history":["private-history"],"expected":"private-label"}`)}
			},
			judgeFunc: func(_ context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
				if q.AgentSuite != suite || q.CandidateVersion == 0 || len(q.Cases) != 0 || restored != ck.scored || (len(q.BaselineProof) > 0) != (restored > 0) {
					t.Fatal("wrong candidate scope")
				}
				return wire.Scorecard{Verdict: wire.Passed, TargetedCandidate: 1, AnchorBaseline: 1, AnchorCandidate: 1, SecurityBlockRate: 1, CandidateTokens: 10}, nil
			},
		},
	}
	_, err := w.RunOnce(t.Context())
	if interrupt > 0 {
		if err == nil || ck.terminal {
			t.Fatal("expected interrupted scoring")
		}
		w.ID = "successor"
		_, err = w.RunOnce(t.Context())
	}
	if err != nil {
		t.Fatal(err)
	}
	if measured != 1 || mutated != 1 || restored != 1 || ck.saved != 1 || ck.scored != 2 || ck.winner != 0 || len(ck.lease.Cases) != 0 {
		t.Fatalf("measured=%d mutated=%d saved=%d scores=%d winner=%d", measured, mutated, ck.saved, ck.scored, ck.winner)
	}
	for _, c := range ck.lease.Campaign.Candidates {
		if c.Score.Verdict != wire.Rejected || c.Score.Reason != "gate_evidence_outside_policy" {
			t.Fatal("missing suite holdout did not veto candidate")
		}
	}
}

func TestCombineTrainingExamplesBeforeApplyingInputLimit(t *testing.T) {
	var inputs []trainingExample
	var extra []json.RawMessage
	for i := 0; i < 32; i++ {
		inputs = append(inputs, trainingExample{id: fmt.Sprintf("personal-%d", i), input: json.RawMessage(`{"prompt":"personal"}`)})
		extra = append(extra, json.RawMessage(fmt.Sprintf(`{"_training_id":"suite-%d","prompt":"suite"}`, i)))
	}
	judge := trainingJudge{failures: func(wire.ArenaRequest) []json.RawMessage { return extra }}
	q := wire.ArenaRequest{AgentSuite: &wire.AgentSuite{}}
	samples, err := (Worker{}).trainingSamples(t.Context(), wire.Lease{}, judge, q, inputs)
	if err != nil || len(samples.inputs) != 32 || len(samples.ids) != 32 {
		t.Fatalf("input window: %v", err)
	}
	for i := 0; i < 16; i++ {
		if samples.ids[2*i] != fmt.Sprintf("suite-%d", i) || samples.ids[2*i+1] != fmt.Sprintf("personal-%d", i) {
			t.Fatalf("incorrect ID at pair %d", i)
		}
	}
	l := personalEvidence(wire.Lease{AgentSuite: q.AgentSuite, Campaign: wire.Campaign{
		AgentSuite: &wire.AgentSuiteRef{}, Candidates: []wire.Candidate{{Version: 1}},
		BusinessFeedbackCount: 2, BusinessFeedbackReasons: map[string]int{"wrong_tool": 1},
	}})
	if l.AgentSuite != nil || l.Campaign.AgentSuite != nil || l.Campaign.Candidates != nil ||
		l.Campaign.BusinessFeedbackCount != 0 || l.Campaign.BusinessFeedbackReasons != nil {
		t.Fatal("suite, business feedback or prior scores available to miner/compiler")
	}
}

func normalizedSuite(t *testing.T, cases []wire.AgentSuiteCase) *wire.AgentSuite {
	t.Helper()
	s, err := (wire.AgentSuiteInput{OperationID: "test", ExpectedVersion: 3, Cases: cases}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	return &s
}

func TestSuiteWithoutFailedTasksCannotStartSynthesis(t *testing.T) {
	t.Run("no feedback", func(t *testing.T) { checkNoTrainableTask(t, 0, nil) })
	t.Run("business votes cannot substitute for a verified failure", func(t *testing.T) {
		checkNoTrainableTask(t, 2, map[string]int{"wrong_tool": 1})
	})
}

func checkNoTrainableTask(t *testing.T, count int, reasons map[string]int) {
	suite := normalizedSuite(t, []wire.AgentSuiteCase{
		{ID: "done", Prompt: "Done?", Answer: "Yes"},
		{ID: "ready", Prompt: "Ready?", Answer: "Yes"},
	})
	ck := &checkpointStore{lease: wire.Lease{
		Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Baseline: json.RawMessage(`{"version":1}`),
		Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1, AgentSuite: &suite.AgentSuiteRef,
			BusinessFeedbackCount: count, BusinessFeedbackReasons: reasons,
			Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}},
		AgentSuite: suite,
	}}
	w := Worker{ID: "worker", Store: ck,
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
			t.Fatal("mined without personal evidence")
			return nil, nil, nil
		}),
		Mutator: mutateFunc(func(context.Context, wire.SynthesisRequest) (wire.Synthesis, error) {
			t.Fatal("synthesized without verified training input")
			return wire.Synthesis{}, nil
		}),
		Arena: trainingJudge{failures: func(wire.ArenaRequest) []json.RawMessage { return nil }},
	}
	if _, err := w.RunOnce(t.Context()); err == nil || !strings.Contains(err.Error(), "no_verified_target_cases") || !ck.terminal || ck.saved != 0 {
		t.Fatalf("campaign ran without a trainable failure: %v", err)
	}
}
