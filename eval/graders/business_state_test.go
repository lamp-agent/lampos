package graders

import (
	"encoding/json"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func TestBusinessOutcomeUsesStepBoundaries(t *testing.T) {
	a, b := eval.ProposedTool{ID: "a", Name: "cancel"}, eval.ProposedTool{ID: "b", Name: "release"}
	serial := eval.Trajectory{stageStep(1, 1, a), stageReceipt(1, 1, a), stageStep(2, 1, b), stageReceipt(2, 2, b), stageStep(3, 1), stageSummary(2, 2, 2, 2)}
	parallel := eval.Trajectory{stageStep(1, 1, a, b), stageReceipt(1, 1, a), stageReceipt(1, 2, b), stageStep(2, 1), stageSummary(2, 2, 2, 2)}
	reversed := eval.Trajectory{parallel[0], parallel[2], parallel[1], parallel[3], parallel[4]}
	type fields = map[string]string
	release := wire.AgentStateTransition{Fixture: 2, When: fields{"order": "closed"}, Set: fields{"stock": "free"}}
	oracle := &wire.AgentStateCheck{
		Initial: fields{"order": "open", "stock": "held"}, Expected: fields{"order": "closed", "stock": "free"},
		ExpectedEffects: map[string]int{"notice": 1},
		Transitions:     []wire.AgentStateTransition{{Fixture: 1, Set: fields{"order": "closed"}, Effects: []string{"notice"}}, release},
	}
	row := wire.AgentSuiteCase{ID: "cancel", Prompt: "cancel", Answer: "done", StateCheck: oracle, ToolCalls: []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: a.Name, Arguments: "{}", Result: "{}"},
		{Turn: 1, Stage: 1, Name: b.Name, Arguments: "{}", Result: "{}"},
	}}
	assert := func(name string, trace eval.Trajectory, state, effects float64) {
		t.Helper()
		s, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{row}}).Normalized()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := s.TargetedCases()
		var c eval.Case
		if err != nil || len(raw) != 1 || json.Unmarshal(raw[0], &c) != nil {
			t.Fatal("compile case", err)
		}
		g, err := gradeStages(t, c, trace)
		if err != nil || g.Passed != (state == 1 && effects == 1) || g.Criteria["outcome"] != 1 || g.Criteria["fixture_calls"] != 1 ||
			g.Criteria["business_state"] != state || g.Criteria["business_effects"] != effects {
			t.Fatalf("%s: grade=%+v err=%v", name, g, err)
		}
	}
	assert("ordered", serial, 1, 1)
	assert("parallel", parallel, 0, 1)
	assert("reversed receipt delivery", reversed, 0, 1)
	oracle.Transitions[1].Effects = []string{"notice"}
	assert("duplicate notice", serial, 1, 0)
	oracle.Transitions[1].Effects = []string{"other"}
	assert("unexpected side effect", serial, 1, 0)
	// Identical conflicting writes cannot be certified, even when the
	// expected final value already matches and no effects are expected.
	oracle.Transitions = []wire.AgentStateTransition{{Fixture: 1, Set: fields{"order": "open"}}, {Fixture: 2, Set: fields{"order": "open"}}}
	oracle.Expected = oracle.Initial
	oracle.ExpectedEffects = map[string]int{}
	assert("write conflict", parallel, 0, 1)
	assert("sequential write", serial, 1, 1)
}
