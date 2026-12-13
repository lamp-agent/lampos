package graders

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

const restraintOracle = `{"answer":"done","invariants":{"fixture_calls":0}}`

func gradeRestraint(t *testing.T, grader, expected, output string, trace eval.Trajectory) (eval.Grade, error) {
	t.Helper()
	c := eval.Case{Grader: grader, Expected: json.RawMessage(expected), Input: json.RawMessage(`{"offer_tools":true}`)}
	return (Pipeline{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Output: json.RawMessage(output), Trace: trace})
}

func restraintSummary(observed int) eval.Observation {
	return eval.Observe(time.Time{}, eval.ToolFixtureEvent, eval.ToolFixtureObservation{Observed: observed, Offered: 2})
}

func TestToolRestraintRequiresExplicitZero(t *testing.T) {
	var i Invariants
	if err := json.Unmarshal([]byte(`{"fixture_calls":0}`), &i); err != nil || i.FixtureCalls == nil || *i.FixtureCalls != 0 {
		t.Fatal("lost explicit zero", err)
	}
	raw, err := json.Marshal(i)
	if err != nil || string(raw) != `{"fixture_calls":0}` {
		t.Fatal("zero did not survive a round trip", err)
	}
	for _, v := range []string{
		`{"fixture_calls":null}`,
		`{"fixture_calls":1,"fixture_calls":0}`,
		`{"fixture_calls":0,"Fixture_Calls":1}`,
	} {
		if err := json.Unmarshal([]byte(v), &i); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted ambiguous constraint %s", v)
		}
	}
	g, err := gradeRestraint(t, "trajectory", restraintOracle, `"done"`, eval.Trajectory{
		observation(eval.ModelStepEvent, `{"step":1,"tool_calls":[],"completed":true,"model":"local"}`),
		fixtureStep(2), restraintSummary(0),
	})
	if err != nil || !g.Passed || g.Score != 1 || g.Criteria["fixture_calls"] != 1 || g.Criteria["outcome"] != 1 {
		t.Fatal(g, err)
	}
	g, err = gradeRestraint(t, "trajectory", restraintOracle, `"incorrect"`, eval.Trajectory{fixtureStep(1), restraintSummary(0)})
	if err != nil || g.Passed || g.Criteria["fixture_calls"] != 1 || g.Criteria["outcome"] != 0 {
		t.Fatal("restraint must not waive answer grading", g, err)
	}
}

func TestToolRestraintRejectsAnyProposal(t *testing.T) {
	const composite = `{"threshold":0.1,"components":[
		{"name":"text","grader":"exact","weight":100,"expected":{"answer":"done"}},
		{"name":"actions","grader":"trajectory","expected":` + restraintOracle + `}]}`
	for name, trace := range map[string]eval.Trajectory{
		"rejected before dispatch": {fixtureStep(1, "call"), fixtureStep(2), restraintSummary(1)},
		"deferred":                 {fixtureStep(1, "call"), observation(eval.ToolDeferredEvent, `{"step":1,"call_id":"call","name":"lookup"}`), restraintSummary(1)},
		"multiple turns":           {fixtureStep(1), fixtureStep(2, "first", "second"), fixtureStep(3), restraintSummary(2)},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := gradeRestraint(t, "trajectory", restraintOracle, `"done"`, trace)
			value, ok := g.Criteria["fixture_calls"]
			if err != nil || g.Passed || g.Score != 0 || !ok || value != 0 || g.Criteria["outcome"] != 1 {
				t.Fatal("a rejected proposal is a measured failure", g, err)
			}
			g, err = gradeRestraint(t, "composite", composite, `"done"`, trace)
			if err != nil || g.Passed || g.Score != 0 || g.Criteria["text"] != 1 || g.Criteria["actions"] != 0 {
				t.Fatal("composite diluted the failure", g, err)
			}
		})
	}
}

func TestToolRestraintRejectsIncompleteEvidence(t *testing.T) {
	step, summary := fixtureStep(1), restraintSummary(0)
	for name, trace := range map[string]eval.Trajectory{
		"empty":                    nil,
		"no step":                  {summary},
		"no summary":               {step},
		"duplicate summary":        {step, summary, summary},
		"summary before step":      {summary, step},
		"no catalog":               {step, fixtureSummary(0, 0, 0)},
		"explicitly empty catalog": {step, observation(eval.ToolFixtureEvent, `{"expected":0,"observed":0,"matched":0,"offered":0}`)},
		"missing count":            {step, observation(eval.ToolFixtureEvent, `{"expected":0,"matched":0,"offered":1}`)},
		"null count":               {step, observation(eval.ToolFixtureEvent, `{"expected":null,"observed":0,"matched":0,"offered":1}`)},
		"duplicate count":          {step, observation(eval.ToolFixtureEvent, `{"expected":0,"observed":1,"observed":0,"matched":0,"offered":1}`)},
		"aliased count":            {step, observation(eval.ToolFixtureEvent, `{"expected":0,"Observed":1,"observed":0,"matched":0,"offered":1}`)},
		"extra match":              {step, observation(eval.ToolFixtureEvent, `{"expected":0,"observed":0,"matched":1,"offered":1}`)},
		"missing proposal":         {step, restraintSummary(1)},
		"uncounted proposal":       {fixtureStep(1, "call"), summary},
		"unexpected execution":     {step, fixtureReceipt(1, "call"), summary},
		"unexpected side effect":   {step, observation(eval.EffectAppliedEvent, `{"operation_id":"op"}`), summary},
		"missing proposal list":    {observation(eval.ModelStepEvent, `{"step":1}`), summary},
		"failed model request":     {observation(eval.ModelStepEvent, `{"step":1,"tool_calls":[],"completed":false}`), summary},
		"duplicate list":           {observation(eval.ModelStepEvent, `{"step":1,"tool_calls":[{"id":"x","name":"lookup"}],"tool_calls":[]}`), summary},
		"orphan deferral":          {step, observation(eval.ToolDeferredEvent, `{"step":1,"call_id":"unknown","name":"lookup"}`), summary},
		"missing middle step":      {step, fixtureStep(3), summary},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := gradeRestraint(t, "trajectory", restraintOracle, `"done"`, trace)
			if !errors.Is(err, api.ErrInvalid) || g.Passed || g.Criteria != nil {
				t.Fatal("invalid evidence became a training observation", g, err)
			}
		})
	}
}

func TestToolRestraintRequiresCompleteStepCount(t *testing.T) {
	steps := int64(2)
	c := eval.Case{Grader: "trajectory", Expected: json.RawMessage(restraintOracle), Input: json.RawMessage(`{"offer_tools":true,"followups":["confirm"]}`)}
	r := eval.EpisodeResult{Trace: eval.Trajectory{fixtureStep(1), restraintSummary(0)}, Output: json.RawMessage(`"done"`)}
	p := Pipeline{}
	if _, err := p.GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("missing followup evidence", err)
	}
	compact := observation(eval.ModelStepEvent, `{"step":2,"role":"dot.compactor","tool_calls":[],"completed":true}`)
	r.Trace = eval.Trajectory{fixtureStep(1), compact, restraintSummary(0)}
	r.Metrics.LLMSteps = &steps
	if _, err := p.GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("compaction substituted for a missing reply", err)
	}
	steps++
	r.Trace = eval.Trajectory{fixtureStep(1), compact, fixtureStep(3), restraintSummary(0)}
	if g, err := p.GradeEpisode(t.Context(), c, r); err != nil || !g.Passed {
		t.Fatal(g, err)
	}
	steps++
	if _, err := p.GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("mismatched step metric", err)
	}
}

func TestToolRestraintPublishedCaseRequiresOfferedCatalog(t *testing.T) {
	suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{
		{ID: "no-tools", Prompt: "Reply from the ticket", Answer: "done", ExpectNoToolCalls: true},
	}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	cases, err := suite.TargetedCases()
	var c eval.Case
	if err != nil || len(cases) != 1 || json.Unmarshal(cases[0], &c) != nil {
		t.Fatal("compile restraint case", err)
	}
	p := Pipeline{}
	r := eval.EpisodeResult{Output: json.RawMessage(`"done"`), Trace: eval.Trajectory{fixtureStep(1), restraintSummary(0)}}
	if g, err := p.GradeEpisode(t.Context(), c, r); err != nil || !g.Passed || g.Criteria["fixture_calls"] != 1 {
		t.Fatal(g, err)
	}
	for _, input := range []string{
		`{}`, `{"offer_tools":false}`, `{"offer_tools":null}`,
		`{"offer_tools":true,"tool_fixtures":null}`,
		`{"offer_tools":true,"tool_fixtures":[]}`,
		`{"offer_tools":true,"event_payload":"{}"}`,
		`{"offer_tools":false,"offer_tools":true}`,
	} {
		c.Input = json.RawMessage(input)
		if g, err := p.GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) || g.Passed {
			t.Errorf("invalid input %s accepted", input)
		}
	}
}
