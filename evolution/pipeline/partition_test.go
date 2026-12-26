package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
)

func workerLease() wire.Lease {
	return wire.Lease{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Baseline: json.RawMessage(`{"version":1}`),
		Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1,
			Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}}}
}

type diagnosticStore struct {
	*checkpointStore
	misses int
}

func (s *diagnosticStore) RecordSuiteDiagnosis(_ context.Context, l wire.Lease, missed int) error {
	if s.terminal || l.Epoch != s.lease.Epoch {
		return api.ErrConflict
	}
	s.terminal = true
	s.misses = missed
	return nil
}

type diagnosticArena struct {
	judgeFunc
	calls int
}

func (a *diagnosticArena) DiagnoseAgentSuite(_ context.Context, q wire.ArenaRequest) (int, error) {
	if len(q.Cases) != 0 || q.CandidateVersion != 0 || !arena.DiagnosticOnly(q) {
		return 0, api.ErrInvalid
	}
	a.calls++
	return len(q.AgentSuite.Cases), nil
}

func TestOneIndependentConversationRunsBaselineDiagnosisOnly(t *testing.T) {
	examples := []wire.AgentSuiteCase{
		{ID: "one", Prompt: "Review", Followups: []string{"Give a code"}, Answer: "A"},
		{ID: "copy", Prompt: " REVIEW ", Followups: []string{"Give    a code"}, Answer: "B"},
	}
	for _, n := range []int{1, 2} {
		lease := workerLease()
		lease.AgentSuite = normalizedSuite(t, examples[:n])
		lease.Campaign.AgentSuite = &lease.AgentSuite.AgentSuiteRef
		lease.Signals = []wire.Signal{{ID: "must-not-mine"}}
		store := &diagnosticStore{checkpointStore: &checkpointStore{lease: lease}}
		driver := &diagnosticArena{}
		w := Worker{ID: "diagnose", Store: store, Arena: driver,
			Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
				t.Fatal("mined personal evidence during suite diagnosis")
				return nil, nil, nil
			}),
			Mutator: mutateFunc(func(context.Context, wire.SynthesisRequest) (wire.Synthesis, error) {
				t.Fatal("generated candidates from one conversation")
				return wire.Synthesis{}, nil
			}),
		}
		if ok, err := w.RunOnce(t.Context()); !ok || err != nil || driver.calls != 1 || store.misses != n || store.saved != 0 || store.scored != 0 {
			t.Fatalf("diagnosis n=%d calls=%d misses=%d err=%v", n, driver.calls, store.misses, err)
		}
		if ok, err := w.RunOnce(t.Context()); ok || err != nil || driver.calls != 1 {
			t.Fatal("replayed terminal diagnosis")
		}
	}
}

func TestMixedSuiteOmitsAdjacentPersonalHistory(t *testing.T) {
	q := wire.ArenaRequest{AgentSuite: normalizedSuite(t, []wire.AgentSuiteCase{
		{ID: "one", Prompt: "Hidden prompt", Answer: "secret"},
		{ID: "two", Prompt: "Other", Answer: "other"},
	}), Cases: []json.RawMessage{json.RawMessage(`{"id":"personal","input":{"prompt":"Review","history":[{"role":"assistant","text":"Hidden prompt"}],"human_correction":"Shorter"},"expected":{"answer":"secret"}}`)}}
	examples, rows, err := trainingInputs(q, false)
	if err != nil || len(examples) != 1 || len(rows) != 1 || string(rows[0]) != `{"id":"personal"}` || string(examples[0].input) != `{"prompt":"Review","human_correction":"Shorter"}` {
		t.Fatalf("unexpected mixed projection: %v", err)
	}
}

type lostProposalReply struct{ *checkpointStore }

func (s lostProposalReply) SaveProposals(ctx context.Context, l wire.Lease, diagnosis string, ps []wire.Proposal) ([]wire.Candidate, error) {
	if _, err := s.checkpointStore.SaveProposals(ctx, l, diagnosis, ps); err != nil {
		return nil, err
	}
	return nil, errors.New("lost commit reply")
}

func TestTakeoverAfterCommittingProposalsBeforeScoring(t *testing.T) {
	for _, name := range []string{"pinned", "legacy", "unsupported", "stale answer"} {
		t.Run(name, func(t *testing.T) {
			lease := workerLease()
			suite := normalizedSuite(t, []wire.AgentSuiteCase{
				{ID: "one", Prompt: "Review", Followups: []string{"Return status"}, Answer: "secret"},
				{ID: "two", Prompt: "Another", Answer: "other"},
			})
			lease.AgentSuite = suite
			lease.Campaign.AgentSuite = &suite.AgentSuiteRef
			ck := &checkpointStore{lease: lease}
			samples, syntheses, evaluations := 0, 0, 0
			expected := arena.ConversationPartition
			w := Worker{ID: "first", Store: lostProposalReply{ck},
				Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
					t.Fatal("unexpected mining")
					return nil, nil, nil
				}),
				Mutator: mutateFunc(func(_ context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
					syntheses++
					return wire.Synthesis{Proposals: []wire.Proposal{
						{Blueprint: json.RawMessage(`{"system_prompt":"improved"}`)},
						{Rejection: "duplicate_candidate"},
					}}, nil
				}),
				Arena: trainingJudge{
					failures: func(q wire.ArenaRequest) []json.RawMessage {
						samples++
						return []json.RawMessage{json.RawMessage(`{"_training_id":"private","prompt":"Review"}`)}
					},
					restore: func(q *wire.ArenaRequest, cs []wire.Candidate) error {
						if q.TrainingPartition != expected || len(cs) != 2 {
							t.Fatal("changed committed partition")
						}
						return nil
					},
					judgeFunc: func(_ context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
						evaluations++
						if q.TrainingPartition != expected || q.CandidateVersion != 2 {
							t.Fatal("wrong partition or candidate")
						}
						return wire.Scorecard{Verdict: wire.Rejected}, nil
					},
				},
			}
			if _, err := w.RunOnce(t.Context()); err == nil || ck.saved != 1 || ck.scored != 0 || ck.lease.Campaign.TrainingPartition != arena.ConversationPartition {
				t.Fatal("proposal was not committed before interruption")
			}
			switch name {
			case "legacy":
				ck.lease.Campaign.TrainingPartition = ""
				expected = arena.LegacyPartition
			case "unsupported":
				ck.lease.Campaign.TrainingPartition = "future"
			case "stale answer":
				ck.lease.AgentSuite.Cases[0].Answer = "changed only final oracle"
			}
			w.ID = "next"
			_, err := w.RunOnce(t.Context())
			if samples != 1 || syntheses != 1 || ck.saved != 1 || !ck.terminal {
				t.Fatal("repeated a committed stage")
			}
			if name == "unsupported" || name == "stale answer" {
				if err == nil || evaluations != 0 || ck.scored != 0 {
					t.Fatal("stale checkpoint reached evaluation")
				}
			} else if err != nil || evaluations != 1 || ck.scored != 1 {
				t.Fatal("lost unscored proposal", err)
			}
		})
	}
}

func TestMixedPartitionFailureIsNotTrainingData(t *testing.T) {
	var rows []json.RawMessage
	for i := 0; i < 4; i++ {
		rows = append(rows, json.RawMessage(fmt.Sprintf(`{"id":"id%d","input":{"prompt":"Repeated"},"expected":{"answer":"different%d"}}`, i, i)))
	}
	for _, v := range []string{arena.ConversationPartition, arena.LegacyPartition} {
		inputs, training, err := trainingInputs(wire.ArenaRequest{TrainingPartition: v, Cases: rows}, false)
		if err == nil || len(inputs) != 0 || len(training) != 0 || strings.Contains(err.Error(), "different") {
			t.Fatal("no independent personal holdout")
		}
	}
}

func TestToolFixtureRequiresPinnedCreatorSuiteAndCurrentTool(t *testing.T) {
	l := workerLease()
	l.AgentSuite = normalizedSuite(t, []wire.AgentSuiteCase{
		{ID: "one", Prompt: "Check order", Answer: "label", ToolCalls: []wire.AgentToolFixture{
			{Turn: 1, Name: "lookup", Arguments: `{"id":"private"}`, Result: `{"status":"private"}`},
		}},
		{ID: "two", Prompt: "Check invoice", Answer: "code"},
	})
	l.Campaign.AgentSuite = &l.AgentSuite.AgentSuiteRef
	rows, err := l.AgentSuite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	if samples, refs, err := trainingInputs(wire.ArenaRequest{Cases: rows}, false); err == nil || len(samples)+len(refs) != 0 {
		t.Fatal("private replay accepted as personal evidence")
	}
	// A later publication has removed the required remote tool. No mining,
	// synthesis or model evaluation should occur with this baseline.
	store := &checkpointStore{lease: l}
	w := Worker{Store: store}
	if err := w.process(t.Context(), l); err == nil || !strings.Contains(err.Error(), "tool_configuration_invalid") || !store.terminal {
		t.Fatal("stale suite ran against undeclared tools", err)
	}
}

func TestCreatorAssertionsCannotUsePersonalInputPath(t *testing.T) {
	for _, field := range []string{`"capture_turns":true`, `"turn_checks":[{"turn":1,"answer":"private"}]`,
		`"offer_tools":true`, `"offer_tools":null`, `"expect_no_tool_calls":true`,
		`"json_schema":"private"`, `"json_schema":null`, `"state_check":{}`, `"state_check":null`,
		`"synthetic_event":"{}"`, `"event_payload":"{}"`, `"event_decision":"publish"`, `"expect_suppressed":false`} {
		raw := json.RawMessage(`{"id":"unverified","input":{"prompt":"query",` + field + `},"expected":{"answer":"label"}}`)
		samples, refs, err := trainingInputs(wire.ArenaRequest{Cases: []json.RawMessage{raw}}, false)
		if err == nil || len(samples)+len(refs) != 0 {
			t.Fatal("unverified checks reached synthesis")
		}
	}
	for _, assertion := range []string{`"fixture_calls":0`, `"state_check":{}`, `"state_check":null`} {
		bare := json.RawMessage(`{"id":"plain","grader":"trajectory","input":{"prompt":"query"},"expected":{"answer":"label","invariants":{` + assertion + `}}}`)
		if samples, refs, err := trainingInputs(wire.ArenaRequest{Cases: []json.RawMessage{bare}}, false); err == nil || len(samples)+len(refs) != 0 {
			t.Fatal("unverified tool assertion reached synthesis")
		}
	}
	suite := normalizedSuite(t, []wire.AgentSuiteCase{{
		ID: "contract", Prompt: "Emit the decision", Grader: "json_schema",
		Answer: `{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`,
	}})
	rows, err := suite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	if samples, refs, err := trainingInputs(wire.ArenaRequest{Cases: rows}, false); err == nil || len(samples)+len(refs) != 0 {
		t.Fatal("a schema-only creator case bypassed the pinned suite and holdout")
	}
}

func TestTakeoverCannotRemineLostPersonalCases(t *testing.T) {
	lease := workerLease()
	lease.Campaign.Candidates = []wire.Candidate{{Ordinal: 1, Version: 2}, {Ordinal: 2, Version: 3}}
	ck := &checkpointStore{lease: lease}
	w := Worker{ID: "restore", Store: ck,
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
			t.Fatal("re-mined committed personal evidence")
			return nil, nil, nil
		}),
		Mutator: mutateFunc(func(context.Context, wire.SynthesisRequest) (wire.Synthesis, error) {
			t.Fatal("synthesized on a missing snapshot")
			return wire.Synthesis{}, nil
		}),
		Arena: judgeFunc(func(context.Context, wire.ArenaRequest) (wire.Scorecard, error) {
			t.Fatal("evaluated against a replacement benchmark")
			return wire.Scorecard{}, nil
		}),
	}
	if _, err := w.RunOnce(t.Context()); err == nil || !strings.Contains(err.Error(), "missing_committed_target_cases") || !ck.terminal {
		t.Fatalf("resumed without evidence: %v", err)
	}
}
