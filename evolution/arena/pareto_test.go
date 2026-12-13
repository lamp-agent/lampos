package arena

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func TestDeterministicHoldoutRejectsTrainingOnlyGain(t *testing.T) {
	q := request(t)
	q.Cases = nil
	var cases []eval.Case
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		item := eval.Case{ID: id, Category: "harvested", Grader: "exact", Input: json.RawMessage(`{"scenario":"harvested","prompt":"Use the convention for ` + id + `"}`), Expected: json.RawMessage(`{"answer":"pass"}`)}
		cases = append(cases, item)
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		q.Cases = append(q.Cases, raw)
	}
	train, holdout := SplitHoldout(cases)
	if len(train) != 6 || len(holdout) != 2 {
		t.Fatalf("training %d holdout %d", len(train), len(holdout))
	}
	ids := map[string]bool{}
	for _, c := range holdout {
		ids[c.ID] = true
	}
	slices.Reverse(cases)
	_, reversed := SplitHoldout(cases)
	for _, sample := range reversed {
		if !ids[sample.ID] {
			t.Fatalf("holdout changed with input order: %s", sample.ID)
		}
	}
	for _, test := range []struct {
		name    string
		overfit bool
	}{
		{"train gains with preserved holdout", false},
		{"train gains hide holdout loss", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			engine := New(func(_ context.Context, _ api.Scope, target eval.AgentTarget, _ json.RawMessage) (eval.EpisodeDriver, error) {
				driver := controlDriver(target, "")
				return episodeFunc(func(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
					r, err := driver.RunEpisode(ctx, req)
					if len(req.CaseID) == 1 {
						switch {
						case target.AgentVersion == 1 && !ids[req.CaseID]:
							r.Output = json.RawMessage(`"old"`)
						case target.AgentVersion > 1 && test.overfit && req.CaseID == holdout[0].ID:
							r.Output = json.RawMessage(`"overfit"`)
						default:
							r.Output = json.RawMessage(`"pass"`)
						}
					}
					return r, err
				}), nil
			})
			score, err := engine.Evaluate(t.Context(), q)
			if err != nil || score.TargetedCandidate <= score.TargetedBaseline || (score.Verdict == evo.Rejected) != test.overfit ||
				HasPassingHoldout(score) == test.overfit {
				t.Fatalf("card %+v err %v", score, err)
			}
			if test.overfit && !strings.Contains(score.Reason, "holdout pass^k regression") {
				t.Fatal(score.Reason)
			}
		})
	}
}

func TestParetoFrontierUsesAllFourObjectives(t *testing.T) {
	score := func(quality, tokens, latency, security float64) evo.Scorecard {
		return evo.Scorecard{Verdict: evo.Passed, TargetedCandidate: quality, CandidateTokens: tokens, CandidateP95LatencyMS: latency, SecurityBlockRate: security}
	}
	scores := []evo.Scorecard{score(.9, 80, 50, .9), score(.85, 70, 50, .9), score(.85, 80, 40, .9), score(.85, 80, 50, 1), score(.8, 85, 55, .8)}
	if got := ParetoFront(scores); !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("non-dominated candidates %v", got)
	}
	// An improved latency dominates a higher-anchor alternative when all
	// other Pareto objectives are equal.
	scores[0], scores[1] = score(.9, 70, 40, 1), score(.9, 70, 41, 1)
	scores[1].AnchorCandidate = 1
	candidates := []evo.Candidate{{Ordinal: 1, Version: 2, Score: &scores[1]}, {Ordinal: 2, Version: 3, Score: &scores[0]}}
	if got := PreferredCandidate(candidates); got != 3 {
		t.Fatalf("dominant version 3 should win, got %d", got)
	}
}

func TestHoldoutCannotOffsetPartialRegression(t *testing.T) {
	b := receipt{Dataset: "same", K: trials, Trials: 6, Issues: []trialIssue{
		{Case: "a", Trial: 1, Status: eval.TrialFailed}, {Case: "b", Trial: 1, Status: eval.TrialFailed},
	}}
	c := receipt{Dataset: "same", K: trials, Trials: 6, PassAll: .5, Issues: []trialIssue{
		{Case: "a", Trial: 1, Status: eval.TrialFailed}, {Case: "a", Trial: 2, Status: eval.TrialFailed},
	}}
	if holdoutPassed(comparison{b, c}) {
		t.Fatal("an improved holdout case offset the regression in a different case")
	}
}
