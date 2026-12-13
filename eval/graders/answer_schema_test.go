package graders

import (
	"encoding/json"
	"strings"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

const routeSchema = `{"type":"object","properties":{
 "queue":{"type":"string","enum":["Refund"]},
 "title":{"type":"string","minLength":1,"maxLength":4},
 "references":{"type":"array","minItems":1,"maxItems":2,"items":{"type":"integer","minimum":1,"maximum":100}},
 "sent":{"type":"boolean","const":false}
},"required":["queue","title","sent"],"additionalProperties":false}`

func compiledSchemaCase(t *testing.T, c wire.AgentSuiteCase) eval.Case {
	t.Helper()
	c.ID, c.Prompt, c.Grader, c.Answer = "support", "Classify this ticket", "json_schema", routeSchema
	suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{c}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := suite.TargetedCases()
	var item eval.Case
	if err != nil || len(rows) != 1 || json.Unmarshal(rows[0], &item) != nil || item.Grader != "trajectory" {
		t.Fatalf("compile %v", err)
	}
	return item
}

func TestSchemaGraderStrictAndBounded(t *testing.T) {
	item := compiledSchemaCase(t, wire.AgentSuiteCase{})
	for _, tc := range []struct {
		answer string
		pass   bool
	}{
		{`{"queue":"Refund","title":"退款🙂","sent":false}`, true},
		{`{"references":[1.0,1e2],"sent":false,"title":"Late","queue":"Refund"}`, true},
		{`{"references":[1e900000000],"sent":false,"title":"Late","queue":"Refund"}`, false},
		{`{"references":[100.0000000000000001],"sent":false,"title":"Late","queue":"Refund"}`, false},
		{`{"references":[],"sent":false,"title":"Late","queue":"Refund"}`, false},
		{`{"queue":"refund","title":"1","sent":false}`, false},
		{`{"queue":"Refund","title":"  ?  ","sent":false}`, false},
		{`{"queue":"Refund","title":"1","sent":true}`, false},
		{`{"queue":"Refund","title":"1","sent":true,"\u0073ent":false}`, false},
		{`{"queue":"Refund","title":"1","sent":false,"private":null}`, false},
		{`{"queue":"Refund","title":"1","sent":false}{}`, false},
		{`{"queue":"Refund","title":"\ud800","sent":false}`, false},
		{`{"queue":"Refund","sent":false}`, false},
		{`{}`, false}, {`[]`, false}, {`null`, false}, {`invalid`, false},
	} {
		output, _ := json.Marshal(tc.answer)
		grade, err := (TrajectoryInvariantGrader{}).GradeEpisode(t.Context(), item, eval.EpisodeResult{Output: output})
		schema, ok := grade.Criteria["json_schema"]
		if err != nil || !ok || grade.Passed != tc.pass || (schema == 1) != tc.pass ||
			grade.Score != schema || grade.Criteria["outcome"] != schema || strings.Contains(grade.Evidence, "Refund") {
			t.Errorf("output %q: %+v %v", tc.answer, grade, err)
		}
	}
}

func TestSchemaGradesFinalEvenWhenIntermediateFails(t *testing.T) {
	item := compiledSchemaCase(t, wire.AgentSuiteCase{Followups: []string{"confirm"}, TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Grader: "json_schema", Answer: routeSchema}}})
	answer := `{"queue":"Refund","title":"退款","sent":false}`
	output, _ := json.Marshal(answer)
	for _, draft := range []string{answer, `{"sent":true}`} {
		grade, err := (TrajectoryInvariantGrader{}).GradeEpisode(t.Context(), item, eval.EpisodeResult{Output: output, IntermediateAnswers: []string{draft}})
		if err != nil || grade.Passed != (draft == answer) || grade.Criteria["json_schema"] != 1 ||
			(grade.Criteria["turn_check_1"] == 1) != (draft == answer) || !grade.Passed && grade.Score != 0 {
			t.Fatal(grade, err)
		}
	}
}

func TestEventSchemaDistinguishesPublicationAndContent(t *testing.T) {
	item := compiledSchemaCase(t, wire.AgentSuiteCase{EventPayload: `{"ticket":42}`})
	for _, tc := range []struct {
		decision, answer string
		event, schema    float64
	}{
		{"suppress", "", 0, 0},
		{"publish", "{}", 1, 0},
		{"publish", `{"queue":"Refund","title":"Late","sent":false}`, 1, 1},
	} {
		output, _ := json.Marshal(tc.answer)
		grade, err := (TrajectoryInvariantGrader{}).GradeEpisode(t.Context(), item, eval.EpisodeResult{Output: output, Trace: eval.Trajectory{eventReceipt(tc.decision)}})
		if err != nil || grade.Proactive == nil || grade.Criteria["event_decision"] != tc.event ||
			grade.Criteria["json_schema"] != tc.schema || grade.Score != tc.schema {
			t.Fatal(grade, err)
		}
	}
}

func TestInvalidSchemasAreGraderErrors(t *testing.T) {
	for _, oracle := range []string{
		`{"invariants":{"json_schema":null}}`,
		`{"invariants":{"json_schema":"{}"}}`,
		`{"invariants":{"json_schema":"{\"$ref\":\"#\"}"}}`,
		`{"invariants":{"json_schema":""},"answer":"x"}`,
	} {
		if _, err := (TrajectoryInvariantGrader{}).GradeEpisode(t.Context(), eval.Case{Expected: json.RawMessage(oracle)}, eval.EpisodeResult{Output: json.RawMessage(`"x"`)}); err == nil {
			t.Errorf("accepted ambiguous rubric %s", oracle)
		}
	}
}
