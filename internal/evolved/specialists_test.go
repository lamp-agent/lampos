package evolved

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
	"github.com/lamp-agent/lampos/eval"
)

type revisionTrial func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error)

func (f revisionTrial) RunEpisode(c context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	return f(c, r)
}
func TestSpecialistGateExecutesEachRevisionAndRejectsReplay(t *testing.T) {
	const agent = "sys.cross-verifier"
	owner := api.Scope{TenantID: "ops", UserID: "release"}
	t.Setenv("LAMP_SPECIALIST_ADMINS", `[{"tenant_id":"ops","user_id":"release"}]`)
	tasks, err := bench.Tasks(agent)
	if err != nil {
		t.Fatal(err)
	}
	c := wire.Campaign{ID: "campaign", AgentID: agent, BaselineVersion: 1}
	byID := map[string]bench.Task{}
	for _, task := range tasks {
		byID[task.ID] = task
		c.CaseIDs = append(c.CaseIDs, task.ID)
	}
	calls := map[int]int{}
	failCandidate := false
	s := specialistSuite{anchors: func(context.Context, wire.ArenaRequest) (wire.Scorecard, error) {
		return wire.Scorecard{Verdict: wire.Passed, AnchorBaseline: 1, AnchorCandidate: 1, SecurityBlockRate: 1, CandidateTokens: 100, Evidence: json.RawMessage(`{"anchor":"fixture"}`)}, nil
	}}
	s.bind = func(_ context.Context, o api.Scope, target eval.AgentTarget, raw json.RawMessage) (eval.EpisodeDriver, error) {
		if o != owner || target.AgentID != agent || (target.AgentVersion == 2) != (string(raw) == `{"system_prompt":"candidate"}`) {
			return nil, api.ErrForbidden
		}
		return revisionTrial(func(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
			task, ok := byID[r.CaseID]
			if !ok || r.AgentTarget != target || r.Trial != 1 {
				return eval.EpisodeResult{}, api.ErrInvalid
			}
			answer := "{}"
			if target.AgentVersion == 2 && !failCandidate {
				a, err := bench.Reference(ctx, task)
				if err != nil {
					return eval.EpisodeResult{}, err
				}
				answer = string(a.Output)
			}
			calls[target.AgentVersion]++
			raw, _ := json.Marshal(answer)
			var steps, tokens int64 = 1, 22
			var latency float64 = 20
			return eval.EpisodeResult{AgentTarget: target, Output: raw, Metrics: eval.TrialMetrics{PromptTokens: &tokens, CompletionTokens: &tokens, LLMSteps: &steps, ElapsedMS: &latency}}, nil
		}), nil
	}
	rows, _, err := s.Mine(t.Context(), wire.Lease{Campaign: c, Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	q := wire.ArenaRequest{CampaignID: c.ID, AgentID: agent, BaselineVersion: 1, CandidateVersion: 2, Baseline: json.RawMessage(`{"system_prompt":"base"}`), Candidate: json.RawMessage(`{"system_prompt":"candidate"}`), Owner: owner, Cases: rows}
	card, err := s.Evaluate(t.Context(), q)
	if err != nil || card.Verdict != wire.Passed {
		t.Fatal(card, err)
	}
	badge, err := s.Validate(c, 2, card)
	if err != nil || badge.Source != "candidate" || badge.Passed != len(tasks) || calls[2] != len(tasks) || calls[1] != len(tasks) || card.TargetedBaseline != 0 {
		t.Fatal("incomplete measurements", badge, err, calls)
	}
	if _, err = s.Validate(c, 3, card); err == nil {
		t.Fatal("different candidate accepted")
	}
	failCandidate = true
	card, err = s.Evaluate(t.Context(), q)
	if err != nil || card.Verdict != wire.Rejected {
		t.Fatal("failed slice accepted", err, card.Verdict)
	}
	q.Cases = q.Cases[:len(q.Cases)-1]
	if _, err = s.Evaluate(t.Context(), q); err == nil {
		t.Fatal("changed slice accepted")
	}
}
