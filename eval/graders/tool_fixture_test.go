package graders

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

func fixtureStep(step int, ids ...string) eval.Observation {
	s := eval.ModelStepObservation{Step: step}
	for _, id := range ids {
		s.ToolCalls = append(s.ToolCalls, eval.ProposedTool{ID: id, Name: "lookup"})
	}
	return eval.Observe(time.Time{}, eval.ModelStepEvent, s)
}

func fixtureReceipt(step int, id string) eval.Observation {
	return eval.Observe(time.Time{}, eval.ToolExecutedEvent, eval.ToolObservation{Step: step, CallID: id, Name: "lookup"})
}

func fixtureSummary(want, observed, matched int) eval.Observation {
	return eval.Observe(time.Time{}, eval.ToolFixtureEvent, eval.ToolFixtureObservation{
		Expected: want, Observed: observed, Matched: matched,
	})
}

func TestFixtureCallsMatchEveryProposalAndReceipt(t *testing.T) {
	trace := eval.Trajectory{
		fixtureStep(1, "a", "b"), fixtureReceipt(1, "b"), fixtureReceipt(1, "a"),
		fixtureStep(2, "a"), fixtureReceipt(2, "a"), fixtureStep(3), fixtureSummary(3, 3, 3),
	}
	for _, tc := range []struct{ name, oracle, output string }{
		{"exact", `"answer":"done"`, `"DONE"`},
		{"contains", `"pattern":"a\\.b"`, `"read a.b"`},
		{"json", `"answer":{"id":42},"parse_json":true`, `"{\"id\":42}"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oracle := "{" + tc.oracle + `,"invariants":{"max_steps":3,"fixture_calls":3}}`
			g, err := check(t, Pipeline{}, "trajectory", oracle, tc.output, trace)
			if err != nil || !g.Passed || g.Score != 1 || g.Criteria["fixture_calls"] != 1 || g.Criteria["outcome"] != 1 || g.Criteria["max_steps"] != 1 {
				t.Fatal(g, err)
			}
		})
	}
	// A successful fixture match does not waive the answer or step criteria.
	for _, oracle := range []string{
		`{"answer":"wrong","invariants":{"fixture_calls":3}}`,
		`{"answer":"done","invariants":{"fixture_calls":3,"max_steps":2}}`,
	} {
		g, err := check(t, Pipeline{}, "trajectory", oracle, `"done"`, trace)
		if err != nil || g.Passed || g.Criteria["fixture_calls"] != 1 {
			t.Fatal(g, err)
		}
	}
}

func TestFixtureCallsCannotBeAveragedAway(t *testing.T) {
	const oracle = `{"answer":"done","invariants":{"fixture_calls":1,"max_steps":2}}`
	const composite = `{"threshold":0.1,"components":[
		{"name":"answer","grader":"exact","expected":{"answer":"done"},"weight":100},
		{"name":"middle","grader":"composite","expected":{"threshold":0.1,"components":[
			{"name":"answer","grader":"exact","expected":{"answer":"done"},"weight":100},
			{"name":"actions","grader":"trajectory","expected":` + oracle + `}]}}]}`
	p := Pipeline{}
	for name, trace := range map[string]eval.Trajectory{
		"missing":         {fixtureStep(1), fixtureSummary(1, 0, 0)},
		"wrong arguments": {fixtureStep(1, "a"), fixtureStep(2), fixtureSummary(1, 1, 0)},
		"extra proposal":  {fixtureStep(1, "a", "b"), fixtureReceipt(1, "a"), fixtureSummary(1, 2, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := check(t, p, "trajectory", oracle, `"done"`, trace)
			value, ok := g.Criteria["fixture_calls"]
			if err != nil || g.Passed || g.Score != 0 || !ok || value != 0 || g.Criteria["outcome"] != 1 || g.Criteria["max_steps"] != 1 {
				t.Fatal(g, err)
			}
			g, err = check(t, p, "composite", composite, `"done"`, trace)
			if err != nil || g.Passed || g.Score != 0 || g.Criteria["answer"] != 1 || g.Criteria["middle"] != 0 {
				t.Fatal(g, err)
			}
		})
	}
	valid := eval.Trajectory{fixtureStep(1, "a"), fixtureReceipt(1, "a"), fixtureStep(2), fixtureSummary(1, 1, 1)}
	g, err := check(t, p, "composite", composite, `"done"`, valid)
	if err != nil || !g.Passed || g.Score != 1 {
		t.Fatal(g, err)
	}
	// Legacy weighted components can still choose "fixture_calls" as a label.
	g, err = check(t, p, "composite", `{"threshold":0.2,"components":[
		{"name":"fixture_calls","grader":"exact","expected":{"answer":"wrong"}},
		{"name":"answer","grader":"exact","expected":{"answer":"done"}}]}`, `"done"`, nil)
	if err != nil || !g.Passed || g.Score != 0.5 {
		t.Fatal(g, err)
	}
}

func TestFixtureCallsInvalidEvidenceIsNotATrainingFailure(t *testing.T) {
	model, receipt, summary := fixtureStep(1, "a"), fixtureReceipt(1, "a"), fixtureSummary(1, 1, 1)
	for name, trace := range map[string]eval.Trajectory{
		"missing summary":         {model, receipt},
		"duplicate summary":       {model, receipt, summary, summary},
		"incomplete counters":     {fixtureStep(1), observation(eval.ToolFixtureEvent, `{"expected":1}`)},
		"null counter":            {model, observation(eval.ToolFixtureEvent, `{"expected":1,"observed":1,"matched":null}`)},
		"mismatched expectation":  {model, receipt, fixtureSummary(2, 1, 1)},
		"negative":                {model, fixtureSummary(1, 1, -1)},
		"impossible match":        {model, receipt, fixtureSummary(1, 0, 1)},
		"missing steps":           {fixtureSummary(1, 0, 0)},
		"duplicate step":          {model, receipt, model, summary},
		"duplicate proposal":      {fixtureStep(1, "a", "a"), receipt, fixtureSummary(1, 2, 1)},
		"unreported proposal":     {fixtureStep(1, "a", "b"), receipt, summary},
		"missing proposal":        {fixtureStep(1), receipt, summary},
		"missing execution":       {model, summary},
		"wrong call id":           {model, fixtureReceipt(1, "b"), summary},
		"wrong step":              {model, fixtureStep(2), fixtureReceipt(2, "a"), summary},
		"wrong tool":              {model, observation(eval.ToolExecutedEvent, `{"step":1,"call_id":"a","name":"other"}`), summary},
		"duplicate execution":     {model, receipt, receipt, summary},
		"execution with no match": {model, receipt, fixtureSummary(1, 1, 0)},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := check(t, Pipeline{}, "trajectory", `{"answer":"ok","invariants":{"fixture_calls":1}}`, `"ok"`, trace)
			if !errors.Is(err, api.ErrInvalid) || g.Passed || g.Criteria != nil {
				t.Fatal(g, err)
			}
		})
	}
}

func TestFixtureCallsBoundsAndLegacyCases(t *testing.T) {
	for _, n := range []string{"9", "-1", "1.5", "null", `"1"`} {
		oracle := `{"answer":"ok","invariants":{"fixture_calls":` + n + `}}`
		if err := json.Unmarshal([]byte(`{"fixture_calls":`+n+`}`), &Invariants{}); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted fixture count %s during decoding: %v", n, err)
		}
		if _, err := check(t, Pipeline{}, "trajectory", oracle, `"ok"`, eval.Trajectory{fixtureStep(1)}); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted fixture count %s: %v", n, err)
		}
	}
	count := 8
	invariants, err := json.Marshal(Invariants{FixtureCalls: &count})
	if err != nil {
		t.Fatal(err)
	}
	trace := eval.Trajectory{fixtureStep(1, "a", "b", "c", "d", "e", "f", "g", "h")}
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		trace = append(trace, fixtureReceipt(1, id))
	}
	trace = append(trace, fixtureSummary(count, count, count))
	g, err := check(t, Pipeline{}, "trajectory", `{"invariants":`+string(invariants)+"}", "", trace)
	if err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	legacy := eval.Trajectory{fixtureStep(1), observation(eval.ToolFixtureEvent, "{}")}
	g, err = check(t, Pipeline{}, "trajectory", `{"answer":"ok","invariants":{"max_steps":1}}`, `"ok"`, legacy)
	if _, present := g.Criteria["fixture_calls"]; err != nil || !g.Passed || present {
		t.Fatal(g, err)
	}
}
