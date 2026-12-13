package graders

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

func turnCase(checks string) eval.Case {
	return eval.Case{ID: "conversation", Grader: "trajectory",
		Input:    json.RawMessage(`{"capture_turns":true,"followups":["second","third","last"]}`),
		Expected: json.RawMessage(`{"answer":"final","invariants":{"turn_checks":` + checks + `}}`)}
}

func TestTurnChecksCombineOutputStepsAndFixtures(t *testing.T) {
	c := turnCase(`[{"turn":1,"answer":"Open  order","grader":"exact"},
		{"turn":2,"answer":"id.*","grader":"contains"},
		{"turn":3,"answer":"{\"x\":1.0,\"y\":\"GO\"}","grader":"json_equal"}]`)
	c.Expected = json.RawMessage(strings.Replace(string(c.Expected), `"invariants":{`, `"invariants":{"max_steps":5,"fixture_calls":1,`, 1))
	trace := eval.Trajectory{
		fixtureStep(1),
		observation("session.answer", `{"seq":2,"role":"assistant","modality":"TEXT"}`),
		fixtureStep(2, "call"), fixtureReceipt(2, "call"), fixtureStep(3),
		observation("session.answer", `{"seq":6,"role":"assistant","modality":"TEXT"}`),
		fixtureStep(4),
		observation("session.answer", `{"seq":8,"role":"assistant","modality":"TEXT"}`),
		fixtureStep(5),
		observation("session.answer", `{"seq":10,"role":"assistant","modality":"TEXT"}`),
		fixtureSummary(1, 1, 1),
	}
	for _, failure := range []string{"success", "turn_check_1", "turn_check_2", "turn_check_3", "fixture_calls"} {
		t.Run(failure, func(t *testing.T) {
			r := eval.EpisodeResult{Trace: trace, Output: json.RawMessage(`"FINAL"`),
				IntermediateAnswers: []string{"  open \n ORDER ", "private-response id.*", `{"y":"go","x":1}`}}
			switch failure {
			case "turn_check_1":
				r.IntermediateAnswers[0] = "private-response"
			case "turn_check_2":
				r.IntermediateAnswers[1] = "private-response id999"
			case "turn_check_3":
				r.IntermediateAnswers[2] = "private-response invalid JSON"
			case "fixture_calls":
				r.Trace = slices.DeleteFunc(slices.Clone(trace), func(e eval.Observation) bool { return e.Type == eval.ToolExecutedEvent })
				r.Trace[len(r.Trace)-1] = fixtureSummary(1, 1, 0)
			}
			grade, err := (Pipeline{}).GradeEpisode(t.Context(), c, r)
			wantScore := 0.0
			if failure == "success" {
				wantScore = 1
			}
			if err != nil || grade.Passed != (failure == "success") || grade.Score != wantScore {
				t.Fatal("unexpected turn verdict", err)
			}
			for _, name := range []string{"outcome", "fixture_calls", "max_steps", "turn_checks", "turn_check_1", "turn_check_2", "turn_check_3"} {
				got, ok := grade.Criteria[name]
				want := 1.0
				if failure == name || name == "turn_checks" && strings.HasPrefix(failure, "turn_check_") {
					want = 0
				}
				if !ok || got != want {
					t.Errorf("%s=%v, present=%t, want %v", name, got, ok, want)
				}
			}
			b, err := json.Marshal(grade)
			if err != nil || strings.Contains(string(b), "private-response") || strings.Contains(string(b), "Open  order") {
				t.Fatal("private answers exposed by grade")
			}
		})
	}
}

func TestTurnChecksSparseIndicesAndCompositeGate(t *testing.T) {
	const checks = `[{"turn":2,"answer":"second","grader":"exact"}]`
	p := Pipeline{}
	c := turnCase(checks)
	r := eval.EpisodeResult{Output: json.RawMessage(`"final"`), IntermediateAnswers: []string{"first", "second", "third"}}
	g, err := p.GradeEpisode(t.Context(), c, r)
	if err != nil || !g.Passed || g.Criteria["turn_check_2"] != 1 || g.Criteria["turn_checks"] != 1 || len(g.Criteria) != 3 {
		t.Fatal(g, err)
	}
	sub := `{"threshold":0.1,"components":[{"name":"final","grader":"exact","weight":100,"expected":{"answer":"final"}},
		{"name":"turn","grader":"trajectory","expected":` + string(c.Expected) + `}]}`
	c.Grader = "composite"
	c.Expected = json.RawMessage(`{"threshold":0.1,"components":[{"name":"final","grader":"exact","weight":100,"expected":{"answer":"final"}},
		{"name":"middle","grader":"composite","expected":` + sub + `}]}`)
	r.IntermediateAnswers[1] = "wrong"
	g, err = p.GradeEpisode(t.Context(), c, r)
	if err != nil || g.Passed || g.Score != 0 || g.Criteria["final"] != 1 || g.Criteria["middle"] != 0 {
		t.Fatal(g, err)
	}
}

func TestTurnChecksRejectIncompleteOrContradictoryEvidence(t *testing.T) {
	const valid = `[{"turn":2,"answer":"ok","grader":"exact"}]`
	r := eval.EpisodeResult{Output: json.RawMessage(`"final"`), IntermediateAnswers: []string{"one", "ok", "three"}}
	invalid := func(c eval.Case, episode eval.EpisodeResult) {
		t.Helper()
		g, err := (Pipeline{}).GradeEpisode(t.Context(), c, episode)
		if !errors.Is(err, api.ErrInvalid) || g.Passed || g.Criteria != nil {
			t.Fatalf("bad evidence became a measured verdict: %v", err)
		}
	}
	for _, checks := range []string{
		"null", "[]", "{}",
		`[{"turn":0,"answer":"ok","grader":"exact"}]`,
		`[{"turn":4,"answer":"ok","grader":"exact"}]`,
		`[{"turn":1,"answer":"ok","grader":"exact"},{"turn":1,"answer":"ok","grader":"exact"}]`,
		`[{"turn":2,"answer":"ok","grader":"exact"},{"turn":1,"answer":"ok","grader":"exact"}]`,
		`[{"turn":1,"answer":"ok","grader":"llm-judge"}]`,
		`[{"turn":1,"answer":" ","grader":"exact"}]`,
		`[{"turn":1,"answer":"not-json","grader":"json_equal"}]`,
		`[{"turn":1,"answer":"ok","grader":"exact","unexpected":1}]`,
	} {
		invalid(turnCase(checks), r)
	}
	for _, input := range []string{
		`{"followups":["a","b","c"]}`,
		`{"capture_turns":false,"followups":["a","b","c"]}`,
		`{"capture_turns":true,"followups":["a","","c"]}`,
		`{"capture_turns":true,"followups":["a"]}`,
		`{"capture_turns":true,"followups":["a","b","c","d"]}`,
	} {
		c := turnCase(valid)
		c.Input = json.RawMessage(input)
		invalid(c, r)
	}
	for _, answers := range [][]string{nil, {"one", "ok"}, {"one", "ok", "three", "four"}, {" ", "ok", "three"}} {
		ep := r
		ep.IntermediateAnswers = answers
		invalid(turnCase(valid), ep)
	}
	short := turnCase(valid)
	short.Input = json.RawMessage(`{"capture_turns":true,"followups":["last"]}`)
	ep := r
	ep.IntermediateAnswers = []string{"ok"}
	invalid(short, ep) // the final reply cannot be an intermediate check
	for _, trace := range []eval.Trajectory{
		{fixtureStep(1), fixtureStep(2)},
		{observation("session.answer", `{"seq":2,"role":"assistant","modality":"TEXT"}`)},
		{observation("session.answer", `{"seq":2,"role":"user","modality":"TEXT"}`)},
	} {
		ep := r
		ep.Trace = trace
		invalid(turnCase(valid), ep)
	}
	steps := int64(5)
	r.Metrics.LLMSteps = &steps
	r.Trace = eval.Trajectory{fixtureStep(1), fixtureStep(2), fixtureStep(3), fixtureStep(4)}
	invalid(turnCase(valid), r)
}
