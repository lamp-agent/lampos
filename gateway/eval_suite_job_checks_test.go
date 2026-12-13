package gateway

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

func TestCreatorRestraintRequiresEveryOffer(t *testing.T) {
	request := providers.ChatRequest{Tools: []providers.ToolDefinition{{Name: "lookup"}, {Name: "refund"}}}
	for _, edit := range []string{"unchanged", "none", "duplicate", "subset", "substitution", "absent", "disabled"} {
		t.Run(edit, func(t *testing.T) {
			trial := &nativeEpisode{}
			f := &fixtureReplay{ep: trial, turn: 1, catalog: fixtureCatalog{names: []string{"lookup", "refund"}}}
			first := request
			switch edit {
			case "none":
				first.Tools = nil
			case "duplicate":
				first.Tools = []providers.ToolDefinition{{Name: "lookup"}, {Name: "lookup"}}
			case "subset":
				first.Tools = first.Tools[:1]
			case "substitution":
				first.Tools = []providers.ToolDefinition{{Name: "lookup"}, {Name: "other"}}
			case "disabled":
				first.ToolChoice = &providers.ToolChoice{Mode: "none"}
			}
			if edit != "absent" {
				f.observeOffer(first)
			}
			f.nextTurn()
			f.observeOffer(request)
			f.finish()
			var counts eval.ToolFixtureObservation
			if len(trial.trace) != 1 || json.Unmarshal(trial.trace[0].Data, &counts) != nil ||
				(counts.Offered == 2) != (edit == "unchanged") {
				t.Fatal("catalog evidence did not match both actual model requests")
			}
		})
	}
}

func TestCreatorRestraintRejectsIncompleteCounts(t *testing.T) {
	test := wire.AgentSuiteCase{ID: "wait", Prompt: "Wait", ExpectNoToolCalls: true, Answer: "OK"}
	zero, one := 0, 1
	for _, row := range []wire.AgentEvalCaseResult{
		{Status: "PASSED"},
		{Status: "PASSED", ToolCallsExpected: &one, ToolCallsObserved: 1, ToolCallsMatched: 1},
		{Status: "PASSED", ToolCallsExpected: &zero, ToolCallsObserved: 1},
		{Status: "FAILED", ToolCallsExpected: &zero, ErrorCode: "tool_calls_mismatch"},
		{Status: "FAILED", ToolCallsExpected: &zero, ToolCallsObserved: 1, ErrorCode: "answer_mismatch"},
		{Status: "ERROR", ToolCallsExpected: &zero, ErrorCode: "trial_failed"},
	} {
		row.ID = test.ID
		job, raw := metricJob(t, []wire.AgentSuiteCase{test}, row)
		if !errors.Is(projectEvalEventMetrics(&job, raw), errEvalUnavailable) {
			t.Fatal("accepted inconsistent tool report", row.Status, row.ErrorCode)
		}
	}
}

func sparseCreatorChecks() wire.AgentSuiteCase {
	return wire.AgentSuiteCase{
		ID: "typed", Prompt: "Draft", Followups: []string{"Update", "Check", "Finish"},
		TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Answer: "initial"}, {Turn: 3, Answer: "ready"}},
		Grader:     "json_schema", Answer: `{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`,
	}
}

func TestCreatorEvalGradeRequiresCompleteChecks(t *testing.T) {
	test := sparseCreatorChecks()
	all := map[string]float64{"turn_checks": 1, "turn_check_1": 1, "turn_check_3": 1, "outcome": 1, "json_schema": 1}
	for _, tc := range []struct {
		name  string
		drop  string
		extra map[string]float64
	}{
		{"missing turn", "turn_check_1", nil},
		{"wrong turn", "turn_check_3", map[string]float64{"turn_check_2": 1}},
		{"extra turn", "", map[string]float64{"turn_check_2": 1}},
		{"turn alias", "", map[string]float64{"turn_check_01": 1}},
		{"aggregate missing", "turn_checks", nil},
		{"aggregate mismatch", "", map[string]float64{"turn_checks": 0}},
		{"not binary", "", map[string]float64{"turn_check_1": .5}},
		{"miss in pass", "", map[string]float64{"turn_check_3": 0, "turn_checks": 0}},
		{"schema missing", "json_schema", nil},
		{"outcome missing", "outcome", nil},
		{"schema mismatch", "", map[string]float64{"json_schema": 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			criteria := maps.Clone(all)
			delete(criteria, tc.drop)
			maps.Copy(criteria, tc.extra)
			r := wire.AgentEvalCaseResult{Status: "PASSED", Steps: 4}
			if recordCreatorGrade(&r, test, &eval.Grade{Passed: true, Criteria: criteria}, "") ||
				r.CheckedTurns != nil || r.FailedTurns != nil || r.JSONSchemaMatched != nil || r.ErrorCode != "" || r.Steps != 4 {
				t.Fatal("invalid grade was accepted or left partial evidence")
			}
		})
	}
	for _, criteria := range []map[string]float64{{"turn_checks": 1}, {"turn_check_2": 1}, {"json_schema": 1}} {
		r := wire.AgentEvalCaseResult{Status: "PASSED"}
		if recordCreatorGrade(&r, wire.AgentSuiteCase{}, &eval.Grade{Passed: true, Criteria: criteria}, "") {
			t.Fatal("plain answer accepted an undeclared check")
		}
	}
	r := wire.AgentEvalCaseResult{Status: "FAILED"}
	if recordCreatorGrade(&r, test, &eval.Grade{Criteria: all}, "") {
		t.Fatal("accepted failure with no measured miss")
	}
	all["turn_checks"], all["turn_check_3"] = 0, 0
	if !recordCreatorGrade(&r, test, &eval.Grade{Criteria: all}, "") || r.ErrorCode != "turn_checks_mismatch" ||
		!slices.Equal(r.CheckedTurns, []int{1, 3}) || !slices.Equal(r.FailedTurns, []int{3}) || r.JSONSchemaMatched == nil || !*r.JSONSchemaMatched {
		t.Fatal("failed draft lost the successful final verdict")
	}
}

func TestCreatorEvalStoredCheckBindings(t *testing.T) {
	test := sparseCreatorChecks()
	match, miss := true, false
	correct := wire.AgentEvalCaseResult{ID: test.ID, Status: "FAILED", ErrorCode: "turn_checks_mismatch", CheckedTurns: []int{1, 3}, FailedTurns: []int{3}, JSONSchemaMatched: &match}
	for _, tc := range []struct {
		name  string
		edit  func(*wire.AgentEvalCaseResult)
		valid bool
	}{
		{"failed turn only", func(r *wire.AgentEvalCaseResult) {}, true},
		{"without diagnosis", func(r *wire.AgentEvalCaseResult) { r.ErrorCode = "" }, true},
		{"both failed", func(r *wire.AgentEvalCaseResult) { r.ErrorCode = "json_schema_mismatch"; r.JSONSchemaMatched = &miss }, true},
		{"turn missing", func(r *wire.AgentEvalCaseResult) { r.CheckedTurns = []int{3} }, false},
		{"duplicate turn", func(r *wire.AgentEvalCaseResult) { r.CheckedTurns = []int{3, 3} }, false},
		{"turn order", func(r *wire.AgentEvalCaseResult) { r.CheckedTurns = []int{3, 1} }, false},
		{"extra turn", func(r *wire.AgentEvalCaseResult) { r.CheckedTurns = []int{1, 2, 3} }, false},
		{"unchecked miss", func(r *wire.AgentEvalCaseResult) { r.FailedTurns = []int{2} }, false},
		{"repeated miss", func(r *wire.AgentEvalCaseResult) { r.FailedTurns = []int{3, 3} }, false},
		{"miss order", func(r *wire.AgentEvalCaseResult) { r.FailedTurns = []int{3, 1} }, false},
		{"missing schema", func(r *wire.AgentEvalCaseResult) { r.JSONSchemaMatched = nil }, false},
		{"false diagnosis", func(r *wire.AgentEvalCaseResult) { r.ErrorCode = "json_schema_mismatch" }, false},
		{"no failed turn", func(r *wire.AgentEvalCaseResult) { r.FailedTurns = nil }, false},
		{"wrong diagnosis", func(r *wire.AgentEvalCaseResult) { r.JSONSchemaMatched = &miss }, false},
		{"pass despite turn", func(r *wire.AgentEvalCaseResult) { r.Status = "PASSED"; r.ErrorCode = "" }, false},
		{"pass despite schema", func(r *wire.AgentEvalCaseResult) {
			r.Status = "PASSED"
			r.ErrorCode = ""
			r.FailedTurns = nil
			r.JSONSchemaMatched = &miss
		}, false},
		{"error with verdict", func(r *wire.AgentEvalCaseResult) { r.Status = "ERROR"; r.ErrorCode = "grading_failed" }, false},
		{"legacy error", func(r *wire.AgentEvalCaseResult) {
			r.Status = "ERROR"
			r.ErrorCode = "invalid_output"
			r.JSONSchemaMatched = nil
		}, true},
		{"ungraded", func(r *wire.AgentEvalCaseResult) {
			*r = wire.AgentEvalCaseResult{ID: test.ID, Status: "ERROR", ErrorCode: "case_timeout"}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := correct
			tc.edit(&result)
			job, raw := metricJob(t, []wire.AgentSuiteCase{test}, result)
			err := projectEvalEventMetrics(&job, raw)
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, errEvalUnavailable) {
				t.Fatalf("want valid=%t, err=%v", tc.valid, err)
			}
			if tc.valid && result.Status == "ERROR" && (job.Cases[0].CheckedTurns != nil || job.Cases[0].FailedTurns != nil) {
				t.Fatal("aborted grade surfaced partial evidence")
			}
		})
	}
}

func TestCreatorEvalStructuredDiagnostics(t *testing.T) {
	alert := metricBrief("alert", false)
	alert.Grader, alert.Answer = "json_schema", sparseCreatorChecks().Answer
	// A false negative must remain measurable even though a suppressed
	// alert has no answer to grade against the required publication schema.
	r := wire.AgentEvalCaseResult{ID: alert.ID, Status: "FAILED", EventDecision: "suppress"}
	g := &eval.Grade{Criteria: map[string]float64{"outcome": 0, "json_schema": 0, "event_decision": 0}}
	if !recordCreatorGrade(&r, alert, g, "") || r.ErrorCode != "event_decision_mismatch" || r.JSONSchemaMatched == nil || *r.JSONSchemaMatched {
		t.Fatal("structured missed alert lost its decision or answer verdict")
	}
	job, raw := metricJob(t, []wire.AgentSuiteCase{alert}, r)
	if err := projectEvalEventMetrics(&job, raw); err != nil || job.EventMetrics == nil || job.EventMetrics.FalseNegatives != 1 {
		t.Fatal("missed structured alert was not counted", err)
	}
	*r.JSONSchemaMatched = true
	if validCreatorChecks(alert, r) {
		t.Fatal("accepted a matching structured answer for a suppressed alert")
	}

	test := wire.AgentSuiteCase{Grader: "json_equal"}
	if code := creatorGradeFailure(test, &eval.Grade{}, `{"n":0,"n":1}`); code != "invalid_json_output" {
		t.Fatalf("ambiguous JSON diagnosed as %s", code)
	}
	if code := creatorGradeFailure(test, &eval.Grade{}, `{"n":0}`); code != "answer_mismatch" {
		t.Fatalf("valid mismatched JSON diagnosed as %s", code)
	}
}
