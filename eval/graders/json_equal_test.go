package graders

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// Exercise both wire paths. A one-turn JSON answer compiles to "exact",
// while a checked followup uses the same oracle in a trajectory.
func TestJSONEqualPublishedCases(t *testing.T) {
	for _, tc := range []struct {
		name, reference, reply string
		pass                   bool
	}{
		{"large exponent", `{"n":1e1000}`, `{"n":10E+999}`, true},
		{"giant exponent", `[1e1000000000000000000000]`, `[10e999999999999999999999]`, true},
		{"giant negative exponent", `-1e-1000000000000000000000`, `-0.1e-999999999999999999999`, true},
		{"giant but different", `1e1000000000000000000000`, `1e1000000000000000000001`, false},
		{"maximum exponent token", "1e" + strings.Repeat("0", 4093) + "2", "100", true},
		{"overlong output token", "100", "1e" + strings.Repeat("0", 4094) + "2", false},
		{"zero", `-0.0e-999999999`, `0`, true},
		{"precision", `{"n":9007199254740993}`, `{"n":9007199254740992}`, false},
		{"fraction", `{"x":1}`, `{"x":1.00000000000000001}`, false},
		{"wrong type", `[1]`, `["1"]`, false},
		{"order and string normalization", `{"x":[null,true],"y":" Go  Up "}`, `{"y":"go up","x":[null,true]}`, true},
		{"array order", `[null,true]`, `[true,null]`, false},
		{"scalar null", `null`, `null`, true},
		{"duplicate", `{"x":1}`, `{"x":0,"x":1}`, false},
		{"escaped duplicate", `{"k":[{"x":1}]}`, `{"k":[{"x":0,"\u0078":1}]}`, false},
		{"unpaired surrogate", `"�"`, `"\ud800"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := wire.AgentSuiteCase{ID: "final", Prompt: "Return the data", Grader: "json_equal", Answer: tc.reference}
			dialogue := row
			dialogue.ID = "dialogue"
			dialogue.Followups = []string{"confirm"}
			dialogue.TurnChecks = []wire.AgentTurnCheck{{Turn: 1, Grader: row.Grader, Answer: row.Answer}}
			suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{row, dialogue}}).Normalized()
			if err != nil {
				t.Fatal(err)
			}
			cases, err := suite.TargetedCases()
			if err != nil || len(cases) != 2 {
				t.Fatal("compile JSON oracles", err)
			}
			for i, raw := range cases {
				var c eval.Case
				if err := json.Unmarshal(raw, &c); err != nil {
					t.Fatal(err)
				}
				output, _ := json.Marshal(tc.reply)
				result := eval.EpisodeResult{Output: output}
				if i == 1 {
					// Keep the final answer correct to expose a dropped turn check.
					result.Output, _ = json.Marshal(tc.reference)
					result.IntermediateAnswers = []string{tc.reply}
				}
				g, err := (Pipeline{}).GradeEpisode(t.Context(), c, result)
				if err != nil || g.Passed != tc.pass {
					t.Fatalf("%s: %+v %v", c.ID, g, err)
				}
				if i == 1 {
					turn, ok := g.Criteria["turn_check_1"]
					if !ok || (turn == 1) != tc.pass || g.Criteria["outcome"] != 1 {
						t.Fatal("inconsistent turn evidence", g)
					}
				}
			}
		})
	}
}

func TestJSONEqualAmbiguousFrozenReferencesAreGraderErrors(t *testing.T) {
	for _, c := range []eval.Case{
		{Grader: "exact", Expected: json.RawMessage(`{"answer":{"x":1,"x":2},"parse_json":true}`)},
		turnCase(`[{"turn":1,"answer":"{\"x\":1,\"x\":2}","grader":"json_equal"}]`),
	} {
		r := eval.EpisodeResult{Output: json.RawMessage(`"invalid model response"`), IntermediateAnswers: []string{"one", "two", "three"}}
		g, err := (Pipeline{}).GradeEpisode(t.Context(), c, r)
		if !errors.Is(err, api.ErrInvalid) || g.Passed || g.Criteria != nil {
			t.Fatal("invalid oracle counted as a trial", g, err)
		}
	}
}

func TestJSONEqualRejectsLossyAnswerTransport(t *testing.T) {
	const oracle = `{"answer":"�","parse_json":true}`
	for _, output := range []string{`"\"\ud800\""`, `"\"` + "\xff" + `\""`} {
		g, err := check(t, Pipeline{}, "exact", oracle, output, nil)
		if err != nil || g.Passed {
			t.Fatal("invalid answer encoding was compared after replacement", g, err)
		}
	}
}
