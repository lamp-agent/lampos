package graders

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

func TestRubricUsesTheIsolatedJudgeAndStrictVerdict(t *testing.T) {
	test := eval.Case{
		Grader:   "rubric",
		Input:    json.RawMessage(`{"scenario":"harvested","prompt":"Add the date","failed_attempt_summary":"Numeric month","human_correction":"Spell the month"}`),
		Expected: json.RawMessage(`{"rubric":"Look for full month names","reference_answer":"29 January"}`),
	}
	result := eval.EpisodeResult{Output: json.RawMessage(`"29 January"`)}
	chat := &judgeChat{response: `{"pass":true,"score":0.9,"reason":"The month is spelled out."}`}
	p := Pipeline{Rubric: &LLMJudgeGrader{chat: chat, model: "isolated"}}
	g, err := p.GradeEpisode(t.Context(), test, result)
	if err != nil || !g.Passed || g.Score != .9 || g.JudgeCalls != 1 || g.JudgeModel != "isolated" {
		t.Fatalf("rubric grade %+v, %v", g, err)
	}
	for _, invalid := range []string{
		`{"pass":false,"score":1.1,"reason":"out of bounds"}`,
		`{"pass":true,"score":0,"reason":"extra","other":true}`,
		`{"pass":true,"score":1,"score":0,"reason":"duplicate"}`,
		`{"pass":true,"score":null,"reason":"missing score"}`,
		`{"pass":true,"score":1}`,
		`{"pass":true,"score":1,"reason":"trailing"} {}`,
	} {
		chat.response = invalid
		if _, err := p.GradeEpisode(t.Context(), test, result); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted %s (%v)", invalid, err)
		}
	}
	if _, err := (Pipeline{}).GradeEpisode(t.Context(), test, result); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("unconfigured judge did not fail closed: %v", err)
	}
}
