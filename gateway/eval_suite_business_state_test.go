package gateway

import (
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway/agenteval"
)

func TestCreatorBusinessVerdictRequiresBothMeasurements(t *testing.T) {
	test := wire.AgentSuiteCase{Answer: "done", ToolCalls: []wire.AgentToolFixture{{Turn: 1, Stage: 1, Name: "cancel", Arguments: "{}", Result: "{}"}},
		StateCheck: &wire.AgentStateCheck{Initial: map[string]string{"order": "open"}, Expected: map[string]string{"order": "closed"},
			ExpectedEffects: map[string]int{}, Transitions: []wire.AgentStateTransition{{Fixture: 1, Set: map[string]string{"order": "closed"}}}}}
	one, zero := 1, 0
	orig := wire.AgentEvalCaseResult{Status: "FAILED", ToolCallsExpected: &one, ToolCallsObserved: 1, ToolCallsMatched: 1, ToolCallsPremature: &zero}
	g := &eval.Grade{Criteria: map[string]float64{"outcome": 1, "fixture_calls": 1, "fixture_order": 1, "business_state": 1}}
	r := orig
	if recordCreatorGrade(&r, test, g, "done") || r.StateMatched != nil {
		t.Fatal("missing effects graded as failure")
	}
	g.Criteria["business_effects"] = 0.5
	if recordCreatorGrade(&r, test, g, "done") {
		t.Fatal("nonbinary verdict accepted")
	}
	g.Criteria["business_effects"] = 0
	if !recordCreatorGrade(&r, test, g, "done") || r.ErrorCode != "business_outcome_mismatch" || r.StateMatched == nil || !*r.StateMatched || r.EffectsMatched == nil || *r.EffectsMatched {
		t.Fatalf("lost independent verdicts: %+v", r)
	}
	invalid := r
	invalid.StateMatched = nil
	if agenteval.ValidCreatorChecks(test, invalid) {
		t.Fatal("partial evidence restored")
	}
	invalid = r
	invalid.Status, invalid.ErrorCode = "PASSED", ""
	if agenteval.ValidCreatorChecks(test, invalid) {
		t.Fatal("passed despite side effects")
	}
	g.Criteria["business_effects"] = 1
	if recordCreatorGrade(&orig, test, g, "done") {
		t.Fatal("failed without a missed criterion")
	}
	test.StateCheck = nil
	if agenteval.ValidCreatorChecks(test, r) {
		t.Fatal("business evidence on a legacy case")
	}
	orig.Status, g.Passed = "PASSED", true
	if recordCreatorGrade(&orig, test, g, "done") {
		t.Fatal("invented business criteria")
	}
	delete(g.Criteria, "business_state")
	delete(g.Criteria, "business_effects")
	if !recordCreatorGrade(&orig, test, g, "done") || orig.StateMatched != nil || orig.EffectsMatched != nil {
		t.Fatal("legacy case regressed")
	}
}
