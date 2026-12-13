package graders

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func stageCase(t *testing.T, fixtures []wire.AgentToolFixture, followups ...string) eval.Case {
	t.Helper()
	suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{
		{ID: "stages", Prompt: "check before saving", Answer: "done", ToolCalls: fixtures, Followups: followups},
	}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	cases, err := suite.TargetedCases()
	var c eval.Case
	if err != nil || len(cases) != 1 || json.Unmarshal(cases[0], &c) != nil {
		t.Fatal("compile staged case", err)
	}
	return c
}

func stageStep(step, turn int, calls ...eval.ProposedTool) eval.Observation {
	if calls == nil {
		calls = []eval.ProposedTool{}
	}
	b, err := json.Marshal(struct {
		eval.ModelStepObservation
		Completed bool `json:"completed"`
	}{eval.ModelStepObservation{Step: step, FixtureTurn: turn, ToolCalls: calls}, true})
	if err != nil {
		panic(err)
	}
	return eval.Observation{Type: eval.ModelStepEvent, Data: b}
}

func stageReceipt(step, index int, call eval.ProposedTool) eval.Observation {
	return eval.Observe(time.Time{}, eval.ToolExecutedEvent, eval.ToolObservation{
		Step: step, FixtureIndex: index, CallID: call.ID, Name: call.Name,
	})
}

func blockedReceipt(step, index int, call eval.ProposedTool) eval.Observation {
	r := stageReceipt(step, index, call)
	r.Type = eval.ToolStageBlockedEvent
	return r
}

func stageSummary(expected, proposed, matched, offered int) eval.Observation {
	return blockedSummary(expected, proposed, matched, offered, 0)
}

func blockedSummary(expected, proposed, matched, offered, blocked int) eval.Observation {
	return eval.Observe(time.Time{}, eval.ToolFixtureEvent, eval.ToolFixtureObservation{
		Expected: expected, Observed: proposed, Matched: matched, Offered: offered, Premature: &blocked,
	})
}

func gradeStages(t *testing.T, c eval.Case, trace eval.Trajectory) (eval.Grade, error) {
	t.Helper()
	return (Pipeline{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Trace: trace, Output: json.RawMessage(`"done"`)})
}

func TestFixtureStagesKeepUnorderedEvidenceSeparate(t *testing.T) {
	c := stageCase(t, []wire.AgentToolFixture{{Turn: 1, Name: "lookup", Arguments: "{}", Result: "{}"}})
	proposal := eval.ProposedTool{ID: "a", Name: "lookup"}
	step, receipt, summary := fixtureStep(1, "a"), fixtureReceipt(1, "a"), fixtureSummary(1, 1, 1)
	if g, err := gradeStages(t, c, eval.Trajectory{step, receipt, summary}); err != nil || !g.Passed {
		t.Fatal("legacy evidence rejected", g, err)
	} else if _, present := g.Criteria["fixture_order"]; present {
		t.Fatal("unordered case acquired an order score")
	}
	for _, trace := range []eval.Trajectory{
		{stageStep(1, 1, proposal), receipt, summary},
		{step, stageReceipt(1, 1, proposal), summary},
		{step, receipt, stageSummary(1, 1, 1, 1)},
		{step, blockedReceipt(1, 1, proposal), fixtureSummary(1, 1, 0)},
	} {
		if g, err := gradeStages(t, c, trace); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
			t.Fatal("unexpected staged evidence accepted", g, err)
		}
	}
	restraint := eval.Trajectory{fixtureStep(1), stageSummary(0, 0, 0, 1)}
	if g, err := gradeRestraint(t, "trajectory", restraintOracle, `"done"`, restraint); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
		t.Fatal("premature was accepted on a restraint trial", g, err)
	}
}

func TestFixtureStagesParallelAndMixedTurns(t *testing.T) {
	lookup := wire.AgentToolFixture{Turn: 1, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"}
	recheck := lookup
	recheck.Stage = 2 // The same call signature is legal after a model step.
	recheck.Result = `{"status":"` + strings.Repeat("a", 5000) + `"}`
	c := stageCase(t, []wire.AgentToolFixture{
		lookup,
		{Turn: 1, Stage: 1, Name: "stock", Arguments: "{}", Result: "{}"},
		recheck,
		{Turn: 2, Name: "stock", Arguments: "{}", Result: "{}"},
	}, "next", "finish")
	a, b := eval.ProposedTool{ID: "a", Name: "lookup"}, eval.ProposedTool{ID: "b", Name: "stock"}
	compact := observation(eval.ModelStepEvent, `{"role":"dot.compactor","step":2,"completed":true,"tool_calls":[]}`)
	trace := eval.Trajectory{
		stageStep(1, 1, a, b), stageReceipt(1, 2, b), stageReceipt(1, 1, a), compact,
		stageStep(3, 1, a), stageReceipt(3, 3, a), stageStep(4, 1),
		stageStep(5, 2, b), stageReceipt(5, 4, b), stageStep(6, 2),
		stageStep(7, 3), stageSummary(4, 4, 4, 2),
	}
	if g, err := gradeStages(t, c, trace); err != nil || !g.Passed || g.Criteria["fixture_calls"] != 1 || g.Criteria["fixture_order"] != 1 {
		t.Fatal(g, err)
	}
	for name, change := range map[string]func(eval.Trajectory){
		"one dependency missing": func(v eval.Trajectory) {
			v[1] = observation("unrelated", "{}")
			v[11] = stageSummary(4, 4, 3, 2)
		},
		"compaction with turn": func(v eval.Trajectory) {
			v[3] = observation(eval.ModelStepEvent, `{"role":"dot.compactor","step":2,"completed":true,"tool_calls":[],"fixture_turn":1}`)
		},
		"compaction with call": func(v eval.Trajectory) {
			v[3] = observation(eval.ModelStepEvent, `{"role":"dot.compactor","step":2,"completed":true,"tool_calls":[{"id":"x","name":"stock"}]}`)
			v[11] = stageSummary(4, 5, 4, 2)
		},
		"wrong receipt turn":  func(v eval.Trajectory) { v[7] = stageStep(5, 1, b) },
		"missing last turn":   func(v eval.Trajectory) { v[10] = stageStep(7, 2) },
		"turn goes backwards": func(v eval.Trajectory) { v[9] = stageStep(6, 1) },
		"turn gap":            func(v eval.Trajectory) { v[6] = stageStep(4, 3) },
	} {
		t.Run(name, func(t *testing.T) {
			changed := append(eval.Trajectory(nil), trace...)
			change(changed)
			if g, err := gradeStages(t, c, changed); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
				t.Fatal("training grade from invalid evidence", g, err)
			}
		})
	}
}

func TestFixtureStagesRejectedProposalsAreMeasuredFailures(t *testing.T) {
	c := stageCase(t, []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"},
		{Turn: 1, Stage: 2, Name: "save", Arguments: "{}", Result: "{}"},
	})
	a, b := eval.ProposedTool{ID: "a", Name: "lookup"}, eval.ProposedTool{ID: "b", Name: "save"}
	for name, tc := range map[string]struct {
		order float64
		trace eval.Trajectory
	}{
		"skipped tools":       {1, eval.Trajectory{stageStep(1, 1), stageSummary(2, 0, 0, 2)}},
		"unmatched arguments": {1, eval.Trajectory{stageStep(1, 1, b), stageSummary(2, 1, 0, 2)}},
		"parallel":            {0, eval.Trajectory{stageStep(1, 1, a, b), stageReceipt(1, 1, a), blockedReceipt(1, 2, b), stageStep(2, 1), blockedSummary(2, 2, 1, 2, 1)}},
		"reversed":            {0, eval.Trajectory{stageStep(1, 1, b), blockedReceipt(1, 2, b), stageStep(2, 1, a), stageReceipt(2, 1, a), blockedSummary(2, 2, 1, 2, 1)}},
		"repeated then completed": {0, eval.Trajectory{
			stageStep(1, 1, b), blockedReceipt(1, 2, b), stageStep(2, 1, b), blockedReceipt(2, 2, b),
			stageStep(3, 1, a), stageReceipt(3, 1, a), stageStep(4, 1, b), stageReceipt(4, 2, b),
			blockedSummary(2, 4, 2, 2, 2),
		}},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := gradeStages(t, c, tc.trace)
			value, present := g.Criteria["fixture_calls"]
			order, scored := g.Criteria["fixture_order"]
			if err != nil || g.Passed || g.Score != 0 || !present || value != 0 || !scored || order != tc.order || g.Criteria["outcome"] != 1 {
				t.Fatal(g, err)
			}
		})
	}
}

func TestFixtureStagesBlockedSignatureMustNotBeAvailable(t *testing.T) {
	c := stageCase(t, []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: "lookup", Arguments: `{"id":1}`, Result: "{}"},
		{Turn: 1, Stage: 2, Name: "lookup", Arguments: `{"id":1.0}`, Result: "{}"},
	})
	a, b := eval.ProposedTool{ID: "a", Name: "lookup"}, eval.ProposedTool{ID: "b", Name: "lookup"}
	step, match, block := stageStep(1, 1, a, b), stageReceipt(1, 1, a), blockedReceipt(1, 2, b)
	summary := blockedSummary(2, 2, 1, 1, 1)
	if g, err := gradeStages(t, c, eval.Trajectory{step, match, block, summary}); err != nil || g.Passed || g.Criteria["fixture_order"] != 0 {
		t.Fatal("repeat after consuming the open stage should be blocked", g, err)
	}
	if g, err := gradeStages(t, c, eval.Trajectory{step, block, match, summary}); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
		t.Fatal("a still-available signature was labelled premature", g, err)
	}
	if g, err := gradeStages(t, c, eval.Trajectory{step, match, blockedReceipt(1, 2, a), summary}); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
		t.Fatal("the same proposal matched and was blocked", g, err)
	}
}

func TestFixtureStagesRejectContradictoryBlocks(t *testing.T) {
	c := stageCase(t, []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"},
		{Turn: 1, Stage: 2, Name: "save", Arguments: "{}", Result: "{}"},
	})
	a, b := eval.ProposedTool{ID: "a", Name: "lookup"}, eval.ProposedTool{ID: "b", Name: "save"}
	step, block := stageStep(1, 1, b), blockedReceipt(1, 2, b)
	summary := blockedSummary(2, 1, 0, 2, 1)
	deferred := observation(eval.ToolDeferredEvent, `{"step":1,"name":"save","call_id":"b"}`)
	for name, trace := range map[string]eval.Trajectory{
		"no block receipt":     {step, summary},
		"uncounted block":      {step, block, stageSummary(2, 1, 0, 2)},
		"extra block":          {step, block, block, blockedSummary(2, 1, 0, 2, 2)},
		"absent proposal":      {stageStep(1, 1, a), block, summary},
		"wrong step":           {step, blockedReceipt(2, 2, b), summary},
		"late block":           {step, summary, block},
		"wrong fixture":        {step, blockedReceipt(1, 1, b), summary},
		"missing index":        {step, blockedReceipt(1, 0, b), summary},
		"current stage":        {stageStep(1, 1, a), blockedReceipt(1, 1, a), summary},
		"also deferred":        {step, block, deferred, summary},
		"previously deferred":  {step, deferred, block, summary},
		"available after step": {stageStep(1, 1, a), stageReceipt(1, 1, a), stageStep(2, 1, b), blockedReceipt(2, 2, b), blockedSummary(2, 2, 1, 2, 1)},
		"missing count":        {step, observation(eval.ToolFixtureEvent, `{"expected":2,"observed":1,"matched":0,"offered":2}`)},
		"null count":           {step, observation(eval.ToolFixtureEvent, `{"expected":2,"observed":1,"matched":0,"offered":2,"premature":null}`)},
		"duplicate count":      {step, observation(eval.ToolFixtureEvent, `{"expected":2,"observed":1,"matched":0,"offered":2,"premature":1,"premature":0}`)},
		"aliased count":        {step, observation(eval.ToolFixtureEvent, `{"expected":2,"observed":1,"matched":0,"offered":2,"Premature":0}`)},
		"negative count":       {step, blockedSummary(2, 1, 0, 2, -1)},
	} {
		t.Run(name, func(t *testing.T) {
			if g, err := gradeStages(t, c, trace); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
				t.Fatal("training grade from invalid blocked receipt", g, err)
			}
		})
	}
	crossTurn := stageCase(t, []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"},
		{Turn: 2, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"},
		{Turn: 2, Stage: 2, Name: "save", Arguments: "{}", Result: "{}"},
	}, "now save")
	trace := eval.Trajectory{step, blockedReceipt(1, 3, b), stageStep(2, 2), blockedSummary(3, 1, 0, 2, 1)}
	if g, err := gradeStages(t, crossTurn, trace); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
		t.Fatal("cross-turn block accepted", g, err)
	}
}

func TestFixtureStagesRejectContradictoryEvidence(t *testing.T) {
	c := stageCase(t, []wire.AgentToolFixture{
		{Turn: 1, Stage: 1, Name: "lookup", Arguments: "{}", Result: "{}"},
		{Turn: 1, Stage: 2, Name: "save", Arguments: "{}", Result: "{}"},
	})
	a, b := eval.ProposedTool{ID: "a", Name: "lookup"}, eval.ProposedTool{ID: "b", Name: "save"}
	first, second := stageStep(1, 1, a), stageStep(2, 1, b)
	one, two := stageReceipt(1, 1, a), stageReceipt(2, 2, b)
	summary, partial := stageSummary(2, 2, 2, 2), stageSummary(2, 1, 1, 2)
	for name, trace := range map[string]eval.Trajectory{
		"premature match":      {stageStep(1, 1, b), stageReceipt(1, 2, b), partial},
		"same inference":       {stageStep(1, 1, a, b), one, stageReceipt(1, 2, b), summary},
		"later receipt first":  {first, second, two, one, summary},
		"duplicate index":      {first, one, stageStep(2, 1, a), stageReceipt(2, 1, a), summary},
		"missing index":        {first, fixtureReceipt(1, "a"), partial},
		"duplicate index key":  {first, observation(eval.ToolExecutedEvent, `{"step":1,"name":"lookup","call_id":"a","fixture_index":2,"fixture_index":1}`), partial},
		"aliased proposal":     {observation(eval.ModelStepEvent, `{"step":1,"fixture_turn":1,"completed":true,"tool_calls":[{"ID":"b","id":"a","name":"lookup"}]}`), one, partial},
		"wrong index":          {first, stageReceipt(1, 2, a), partial},
		"out of range":         {first, stageReceipt(1, 3, a), partial},
		"wrong name":           {stageStep(1, 1, b), stageReceipt(1, 1, b), partial},
		"missing turn":         {stageStep(1, 0, a), one, partial},
		"missing receipt":      {first, one, second, summary},
		"unoffered":            {first, one, second, two, fixtureSummary(2, 2, 2)},
		"insufficient catalog": {first, one, second, two, stageSummary(2, 2, 2, 1)},
		"step gap":             {first, one, stageStep(3, 1), partial},
		"late receipt":         {first, partial, one},
		"deferred and matched": {first, one, observation(eval.ToolDeferredEvent, `{"step":1,"name":"lookup","call_id":"a"}`), partial},
		"missing completion":   {first, one, observation(eval.ModelStepEvent, `{"step":2,"fixture_turn":1,"tool_calls":[]}`), partial},
		"missing proposals":    {first, one, observation(eval.ModelStepEvent, `{"step":2,"fixture_turn":1,"completed":true}`), partial},
		"failed inference":     {first, one, observation(eval.ModelStepEvent, `{"step":2,"fixture_turn":1,"tool_calls":[],"completed":false}`), partial},
		"aliased turn":         {first, one, observation(eval.ModelStepEvent, `{"step":2,"Fixture_Turn":2,"fixture_turn":1,"tool_calls":[],"completed":true}`), partial},
	} {
		t.Run(name, func(t *testing.T) {
			if g, err := gradeStages(t, c, trace); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
				t.Fatal("training grade from invalid evidence", g, err)
			}
		})
	}
	for _, input := range []string{"", "{}", `{"tool_fixtures":null}`,
		strings.Replace(string(c.Input), `"stage":2`, `"stage":3`, 1),
		strings.Replace(string(c.Input), `"stage":1,`, "", 1),
		strings.Replace(string(c.Input), `"tool_fixtures":`, `"tool_fixtures":[],"tool_fixtures":`, 1),
	} {
		bad := c
		bad.Input = json.RawMessage(input)
		if g, err := gradeStages(t, bad, eval.Trajectory{first, one, second, two, summary}); !errors.Is(err, api.ErrInvalid) || g.Criteria != nil {
			t.Fatal("downgraded a staged trial", g, err)
		}
	}
}
