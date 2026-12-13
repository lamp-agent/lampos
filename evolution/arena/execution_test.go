package arena

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

func TestIndependentExecutionGate(t *testing.T) {
	ctx := t.Context()
	c := evo.Candidate{Version: 2, MutationDiff: json.RawMessage(`{"skill":{"name":"normalize","transform":"unique_strings"}}`), SkillDigests: []string{"sha256:" + strings.Repeat("a", 64)}}
	for _, auto := range []bool{false, true} {
		c.Score = &evo.Scorecard{Verdict: evo.Passed, TargetedCandidate: 1}
		if err := CheckExecution(ctx, c, nil, auto, nil, c.Score); err != nil || ReadyForRollout(c) || c.Score.ExecutionStatus != GuidanceOnly || (c.Score.Verdict == evo.Rejected) != auto {
			t.Fatal(auto, c.Score, err)
		}
	}
	c.Score = &evo.Scorecard{Verdict: evo.Passed}
	verify := func(context.Context, ExecutionTarget) error { return errors.New("private failure") }
	if err := CheckExecution(ctx, c, nil, false, verify, c.Score); err != nil || c.Score.Verdict != evo.Rejected || c.Score.ExecutionStatus != ExecutionFailed || strings.Contains(c.Score.Reason, "private") {
		t.Fatal(c.Score, err)
	}
	c.Score = &evo.Scorecard{Verdict: evo.Passed}
	verify = func(context.Context, ExecutionTarget) error { return nil }
	if err := CheckExecution(ctx, c, nil, true, verify, c.Score); err != nil || !ReadyForRollout(c) {
		t.Fatal(c.Score, err)
	}
	c.Score.ExecutionDigest = "other"
	if ReadyForRollout(c) {
		t.Fatal("replayed unrelated receipt")
	}
	c.Score.ExecutionDigest = c.SkillDigests[0]
	for _, diff := range []string{`{"browser_workflow":{"skill_name":"normalize"}}`, `{"skill":{"name":"normalize","script":"print(0)"}}`} {
		other := c
		other.MutationDiff = json.RawMessage(diff)
		if ReadyForRollout(other) {
			t.Fatal("transform receipt changed authority")
		}
	}
	computer := []json.RawMessage{json.RawMessage(`{"input":{"tools":["computer_browser_click"]}}`)}
	if err := CheckExecution(ctx, c, computer, true, verify, c.Score); err != nil || ReadyForRollout(c) || c.Score.Verdict != evo.Rejected {
		t.Fatal(c.Score, err)
	}
}

func TestVerifiedCandidateBeatsGuidanceOnlyWinner(t *testing.T) {
	candidates := []evo.Candidate{
		{Version: 2, MutationDiff: json.RawMessage(`{"browser_workflow":{}}`), Score: &evo.Scorecard{Verdict: evo.Passed, ExecutionStatus: GuidanceOnly, TargetedCandidate: 1}},
		{Version: 3, MutationDiff: json.RawMessage(`{"prompt_guidance":"Cite sources."}`), Score: &evo.Scorecard{Verdict: evo.Passed, TargetedCandidate: .8}},
	}
	if got := PreferredCandidate(candidates); got != 3 {
		t.Fatal("guide-only winner masked verified change", got)
	}
}
