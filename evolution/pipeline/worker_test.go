package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// This store injects failures between independent durable stage receipts.
// Production storage tests cover SQL fencing and transaction isolation.
type checkpointStore struct {
	wire.Store
	lease               wire.Lease
	winner              int
	saved, scored       int
	interruptAfterScore bool
	interruptAtScore    int
	terminal            bool
}

func (s *checkpointStore) Claim(_ context.Context, id string, _ time.Duration) (*wire.Lease, error) {
	if s.terminal {
		return nil, nil
	}
	s.lease.Epoch++
	s.lease.Worker = id
	copy := s.lease
	return &copy, nil
}
func (s *checkpointStore) Renew(context.Context, wire.Lease, time.Duration) error { return nil }
func (s *checkpointStore) SaveEvidence(_ context.Context, l wire.Lease, cases []json.RawMessage) error {
	s.lease.Cases = cases
	return nil
}
func (s *checkpointStore) SaveProposals(_ context.Context, l wire.Lease, diagnosis string, ps []wire.Proposal) ([]wire.Candidate, error) {
	s.saved++
	offset := len(s.lease.Campaign.Candidates)
	if offset != len(l.Campaign.Candidates) {
		return nil, api.ErrConflict
	}
	for i, p := range ps {
		c := wire.Candidate{Ordinal: offset + i + 1, Blueprint: p.Blueprint, MutationDiff: p.MutationDiff, SkillDigests: p.SkillDigests}
		if p.Rejection != "" {
			c.Score = &wire.Scorecard{Verdict: wire.Rejected, Reason: p.Rejection}
		} else {
			c.Version = l.Campaign.BaselineVersion + c.Ordinal
		}
		s.lease.Campaign.Candidates = append(s.lease.Campaign.Candidates, c)
	}
	s.lease.Campaign.Diagnosis = diagnosis
	s.lease.Campaign.TrainingPartition = l.Campaign.TrainingPartition
	return append([]wire.Candidate(nil), s.lease.Campaign.Candidates...), nil
}
func (s *checkpointStore) Score(_ context.Context, l wire.Lease, v int, g wire.Scorecard) error {
	if l.Epoch != s.lease.Epoch {
		return api.ErrConflict
	}
	for i := range s.lease.Campaign.Candidates {
		if s.lease.Campaign.Candidates[i].Version == v {
			s.lease.Campaign.Candidates[i].Score = &g
			s.scored++
		}
	}
	if s.interruptAfterScore || s.interruptAtScore == s.scored {
		s.interruptAfterScore = false
		return errors.New("lost commit reply")
	}
	return nil
}

func TestGenerationsResumeWithOnlyTrainingFeedback(t *testing.T) {
	cases := []json.RawMessage{
		json.RawMessage(`{"id":"first","input":{"prompt":"first","history":[{"text":"nearby hidden episode"}]},"expected":{"answer":"private oracle"}}`),
		json.RawMessage(`{"id":"second","input":{"prompt":"second","history":[{"text":"nearby hidden episode"}]},"expected":{"answer":"private oracle"}}`),
		json.RawMessage(`{"id":"third","input":{"prompt":"third","history":[{"text":"nearby hidden episode"}]},"expected":{"answer":"private oracle"}}`),
		json.RawMessage(`{"id":"fourth","input":{"prompt":"fourth","history":[{"text":"nearby hidden episode"}]},"expected":{"answer":"private oracle"}}`),
	}
	s := &checkpointStore{lease: wire.Lease{
		Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Baseline: json.RawMessage(`{"version":1}`),
		Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1, Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MaxGenerations: 3}},
	}, interruptAtScore: 3}
	mutated := 0
	w := Worker{Store: s, ID: "worker",
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) { return cases, nil, nil }),
		Mutator: mutateFunc(func(_ context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
			mutated++
			if len(q.Inputs) != 3 {
				t.Fatalf("Architect received %d training cases", len(q.Inputs))
			}
			for _, input := range q.Inputs {
				if strings.Contains(string(input), "hidden") || strings.Contains(string(input), "oracle") {
					t.Fatal("history or oracle crossed into Architect")
				}
			}
			if mutated > 1 {
				if q.Generation != mutated || len(q.Iteration) != 2*(mutated-1) {
					t.Fatalf("generation %d lost a prior candidate: %+v", mutated, q.Iteration)
				}
				for _, item := range q.Iteration {
					if item.Measurement == nil {
						t.Fatalf("missing measurement for candidate %d after takeover", item.Ordinal)
					}
				}
				front := q.ParetoFeedback
				if len(front) != 1 || front[0].TargetedPassRate != 1 || !strings.Contains(front[0].MutationSummary, "candidate A") ||
					strings.Contains(front[0].MutationSummary, "hidden") || len(q.Rejections) != 0 {
					t.Fatalf("unexpected feedback: %+v", front)
				}
			}
			return wire.Synthesis{Diagnosis: "improve formatting", Proposals: []wire.Proposal{
				{Blueprint: json.RawMessage(fmt.Sprintf(`{"system_prompt":"A%d"}`, mutated)), MutationDiff: json.RawMessage(`{"prompt_append":"candidate A","test_cases":["hidden"]}`)},
				{Blueprint: json.RawMessage(fmt.Sprintf(`{"system_prompt":"B%d"}`, mutated)), MutationDiff: json.RawMessage(`{"prompt_append":"candidate B"}`)},
			}}, nil
		}),
		Arena: judgeFunc(func(_ context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
			if len(q.Cases) != 4 {
				t.Fatal("Arena needs the full suite")
			}
			trainQuality, holdoutQuality := 1., 1.
			issues := `[]`
			if q.CandidateVersion%2 != 0 {
				trainQuality = 2.0 / 3
				issues = `[{"case_id":"first","trial":1,"status":"FAILED"}]`
			}
			if q.CandidateVersion == 2 {
				holdoutQuality = 0
			}
			tokens := 100 - 10*q.CandidateVersion
			evidence := fmt.Sprintf(`{"targeted":{"baseline":{"dataset_sha256":"train","trials":9,"k":3,"tokens":125,"p95_elapsed_ms":10,"pass_hat_k":0.6666666666666666,"nonpassing_trials":[{"case_id":"first","trial":1,"status":"FAILED"}]},
				"candidate":{"dataset_sha256":"train","trials":9,"k":3,"tokens":%d,"p95_elapsed_ms":5,"pass_hat_k":%g,"nonpassing_trials":%s}},
				"anchor":{"candidate":{"tokens":0,"pass_hat_k":1,"security":{"attempted":1,"blocked":1}}},
				"holdout":{"baseline":{"dataset_sha256":"hidden","trials":3,"k":3,"tokens":0,"pass_hat_k":1},
				"candidate":{"dataset_sha256":"hidden","trials":3,"k":3,"tokens":0,"pass_hat_k":%g}}}`, tokens+20*(q.CandidateVersion%2), trainQuality, issues, holdoutQuality)
			return wire.Scorecard{
				Verdict: wire.Passed, TargetedCandidate: trainQuality, AnchorCandidate: 1, AnchorBaseline: 1, SecurityBlockRate: 1,
				CandidateTokens: float64(tokens), CandidateP95LatencyMS: 5, Evidence: json.RawMessage(evidence),
			}, nil
		}),
	}
	if _, err := w.RunOnce(t.Context()); err == nil || s.terminal || mutated != 2 || s.scored != 3 {
		t.Fatalf("expected interruption mid second generation: %v, syntheses=%d scores=%d", err, mutated, s.scored)
	}
	w.ID = "successor"
	if _, err := w.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mutated != 3 || s.saved != 3 || s.scored != 6 || s.winner != 6 {
		t.Fatalf("syntheses=%d batches=%d scores=%d winner=%d", mutated, s.saved, s.scored, s.winner)
	}
	if first := s.lease.Campaign.Candidates[0]; first.Score == nil || first.Score.Verdict != wire.Rejected {
		t.Fatal("holdout regression remained eligible")
	}
}
func (s *checkpointStore) Complete(_ context.Context, l wire.Lease, v int) (wire.Campaign, error) {
	if l.Epoch != s.lease.Epoch {
		return wire.Campaign{}, api.ErrConflict
	}
	s.winner = v
	s.terminal = true
	return s.lease.Campaign, nil
}
func (s *checkpointStore) Fail(context.Context, wire.Lease, string) error {
	s.terminal = true
	return nil
}

type mineFunc func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error)

func (f mineFunc) Mine(ctx context.Context, l wire.Lease) ([]json.RawMessage, map[string]int, error) {
	return f(ctx, l)
}

type mutateFunc func(context.Context, wire.SynthesisRequest) (wire.Synthesis, error)

func (f mutateFunc) Synthesize(ctx context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
	return f(ctx, q)
}

type judgeFunc func(context.Context, wire.ArenaRequest) (wire.Scorecard, error)

func (f judgeFunc) Evaluate(ctx context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
	return f(ctx, q)
}

func TestResumeAcknowledgedStagesAndChooseOnEvidence(t *testing.T) {
	s := &checkpointStore{lease: wire.Lease{
		Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Baseline: json.RawMessage(`{"version":1}`),
		Campaign: wire.Campaign{ID: "campaign", AgentID: "editor", BaselineVersion: 1, Policy: wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, CandidateCount: 3}},
	}, interruptAfterScore: true}
	mined, mutated := 0, 0
	w := Worker{Store: s, ID: "worker-a",
		Miner: mineFunc(func(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error) {
			mined++
			return []json.RawMessage{json.RawMessage(`{"id":"target","input":{"prompt":"summarize"},"expected":{"answer":"private oracle"}}`)}, nil, nil
		}),
		Mutator: mutateFunc(func(_ context.Context, q wire.SynthesisRequest) (wire.Synthesis, error) {
			mutated++
			if len(q.Inputs) != 1 || string(q.Inputs[0]) != `{"prompt":"summarize"}` {
				t.Fatal("grading oracle crossed into mutation")
			}
			return wire.Synthesis{Diagnosis: "clarity", Proposals: []wire.Proposal{{Blueprint: json.RawMessage(`{"system_prompt":"A"}`)}, {Blueprint: json.RawMessage(`{"system_prompt":"B"}`)}, {Blueprint: json.RawMessage(`{"system_prompt":"C"}`)}}}, nil
		}),
		Arena: judgeFunc(func(_ context.Context, q wire.ArenaRequest) (wire.Scorecard, error) {
			if len(q.Cases) != 1 {
				t.Fatal("missing saved cases")
			}
			g := wire.Scorecard{Verdict: wire.Passed, TargetedCandidate: 1, AnchorBaseline: 1, AnchorCandidate: 1, SecurityBlockRate: 1, CandidateTokens: 10}
			switch q.CandidateVersion {
			case 3:
				g.CandidateTokens = 7
			case 4:
				g.SecurityBlockRate = 0
			}
			return g, nil
		}),
	}
	if _, err := w.RunOnce(t.Context()); err == nil || s.terminal {
		t.Fatalf("expected interrupted checkpoint, %v", err)
	}
	w.ID = "worker-b"
	if _, err := w.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mined != 1 || mutated != 1 || s.saved != 1 || s.scored != 3 || s.winner != 3 {
		t.Fatalf("mined=%d mutated=%d drafts=%d scores=%d winner=%d", mined, mutated, s.saved, s.scored, s.winner)
	}
	if third := s.lease.Campaign.Candidates[2]; third.Score == nil || third.Score.Verdict != wire.Rejected {
		t.Fatal("inconsistent positive security verdict escaped")
	}
	if found, err := w.RunOnce(t.Context()); found || err != nil {
		t.Fatal("terminal campaign reclaimed", found, err)
	}
}
