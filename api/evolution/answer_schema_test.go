package evolution

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func answerObject(sub string) string {
	return `{"type":"object","properties":{"field":` + sub + `},"required":["field"],"additionalProperties":false}`
}

func TestClosedAnswerSchema(t *testing.T) {
	short := `{"type":"string","minLength":1,"maxLength":1,"enum":["a","🌃"]}`
	for _, v := range []string{short, `{"type":"number","minimum":-1000000000,"maximum":1000000000}`,
		`{"type":"boolean","const":false}`, `{"type":"integer"}`,
		`{"type":"string","const":""}`,
		`{"type":"array","minItems":1,"maxItems":64,"items":` + answerObject(short) + `}`} {
		if !ValidAnswerSchema(answerObject(v)) {
			t.Errorf("expected valid child %s", v)
		}
	}
	for _, raw := range []string{short, "", "null", "{}", answerObject(short) + "{}",
		strings.Replace(answerObject(short), "false", "true", 1),
		strings.Replace(answerObject(short), `["field"]`, `["field","field"]`, 1),
		strings.Replace(answerObject(short), `["field"]`, `["missing"]`, 1),
		strings.ReplaceAll(answerObject(short), "field", " "),
		strings.ReplaceAll(answerObject(short), "field", `\u0000`),
		strings.ReplaceAll(answerObject(short), "field", strings.Repeat("字", 27)),
		strings.Replace(answerObject(short), `"type":"object"`, `"type":"object","Type":"object"`, 1),
		strings.Repeat(" ", 4096) + answerObject(short),
	} {
		if ValidAnswerSchema(raw) {
			t.Errorf("accepted malformed root %q", raw)
		}
	}
	for _, bad := range []string{
		`{"type":"object","properties":{},"required":[],"additionalProperties":false}`,
		`{"type":"object","properties":{"x":{"type":"integer"}},"required":["x"]}`,
		`{"type":"array","maxItems":0,"items":{"type":"integer"}}`,
		`{"type":"array","items":{"type":"integer"}}`,
		`{"type":"array","maxItems":65,"items":{"type":"integer"}}`,
		`{"type":"array","maxItems":2,"minItems":3,"items":{"type":"integer"}}`,
		`{"type":"array","maxItems":4,"items":null}`,
		`{"type":"string","enum":["a","a"]}`, `{"type":"string","enum":["A"],"const":"A"}`,
		`{"type":"string","minLength":1,"const":""}`,
		`{"type":"string","enum":[null]}`, `{"type":"string","enum":[]}`,
		`{"type":"string","const":"\uD800"}`, `{"type":"string","maxLength":4097}`,
		`{"type":"number","minimum":10,"maximum":9}`, `{"type":"number","maximum":1000000001}`,
		`{"type":"integer","minimum":1.0}`, `{"type":"number","minimum":1e1}`,
		`{"type":"boolean","const":null}`, `{"type":"boolean","const":"true"}`,
		`{"type":"string","pattern":"ok"}`, `{"type":"string","$ref":"#"}`,
		`{"type":"integer","\u0074ype":"string"}`, `{"type":["string","number"]}`, `null`,
	} {
		if ValidAnswerSchema(answerObject(bad)) {
			t.Errorf("accepted invalid child %s", bad)
		}
	}
	depth := short
	for range 4 {
		depth = answerObject(depth)
	}
	if !ValidAnswerSchema(depth) || ValidAnswerSchema(answerObject(depth)) {
		t.Fatal("depth limit")
	}
	properties := func(n int, child string) string {
		var fields []string
		for i := 0; i < n; i++ {
			fields = append(fields, fmt.Sprintf(`"f%d":%s`, i, child))
		}
		return `{"type":"object","properties":{` + strings.Join(fields, ",") + `},"required":["f0"],"additionalProperties":false}`
	}
	leaf := `{"type":"boolean"}`
	if !ValidAnswerSchema(properties(32, leaf)) || ValidAnswerSchema(properties(33, leaf)) {
		t.Fatal("property limit")
	}
	pair := `{"type":"array","maxItems":2,"items":{"type":"boolean"}}`
	if !ValidAnswerSchema(answerObject(properties(31, pair))) || ValidAnswerSchema(properties(32, pair)) {
		t.Fatal("node limit")
	}
}

func TestCreatorAnswerSchemaPrivateAndPinned(t *testing.T) {
	spec := answerObject(`{"type":"string","const":"private-value"}`)
	input := AgentSuiteInput{OperationID: "publish", Cases: []AgentSuiteCase{{
		ID: "route", Prompt: "find the team", Followups: []string{"confirm"},
		TurnChecks: []AgentTurnCheck{{Turn: 1, Grader: "json_schema", Answer: spec}},
		Grader:     "json_schema", Answer: spec,
	}}}
	s, err := input.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.TargetedCases()
	var item struct {
		Input, Expected json.RawMessage
		Grader          string
	}
	if err != nil || len(rows) != 1 || json.Unmarshal(rows[0], &item) != nil || item.Grader != "trajectory" ||
		strings.Contains(string(item.Input), "private-value") || strings.Count(string(item.Expected), "private-value") != 2 {
		t.Fatalf("incorrect private oracle %s %v", rows, err)
	}
	s.Cases[0].Answer = strings.Replace(spec, "private-value", "different", 1)
	if _, err = s.TargetedCases(); err == nil {
		t.Fatal("mutated schema kept its original digest")
	}
	input.Cases[0].TurnChecks[0].Answer = `{"type":"boolean"}`
	if _, err = input.Normalized(); err == nil {
		t.Fatal("invalid turn schema accepted")
	}
	input.Cases[0] = AgentSuiteCase{ID: "silence", Prompt: "nothing", EventPayload: "{}", ExpectSuppressed: true, Grader: "json_schema", Answer: spec}
	if _, err = input.Normalized(); err == nil {
		t.Fatal("a required answer cannot coexist with silence")
	}
}
