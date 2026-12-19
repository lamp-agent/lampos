package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
)

func TestCreatorStagedToolEpisodes(t *testing.T) {
	var contacted atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacted.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer remote.Close()
	const agent = "invoice-review"
	snap := registry.Snapshot{
		Definition: registry.Definition{ID: agent, OwnerUserID: "creator", LatestVersion: 1, Visibility: registry.Private, Status: registry.Active, Archetype: registry.Companion},
		Version:    registry.Version{AgentID: agent, Version: 1, SystemPrompt: "Check the requested records.", MemoryPolicy: registry.NoMemory},
	}
	for _, name := range []string{"find_invoice", "read_balance", "other_service"} {
		snap.Version.RemoteTools = append(snap.Version.RemoteTools, api.RemoteToolSpec{
			Name: name, Description: "Read a record", Type: api.RemoteHTTP, EndpointURL: remote.URL + "/records",
			SigningSecret: "TRIAL_SECRET_REFERENCE", SideEffectClass: api.ReadOnly,
			ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`),
		})
	}
	a := wire.AgentToolFixture{Turn: 1, Stage: 1, Name: "find_invoice", Arguments: `{"id":"private-id"}`, Result: `{"status":"fixture-alpha"}`}
	b := wire.AgentToolFixture{Turn: 1, Stage: 2, Name: "read_balance", Arguments: `{"id":"balance-id"}`, Result: `{"status":"fixture-beta"}`}
	c := wire.AgentToolFixture{Turn: 1, Stage: 2, Name: a.Name, Arguments: `{"id":"other-id"}`, Result: `{"status":"fixture-gamma"}`}
	parallel, recheck, next, unordered, later := b, c, c, a, b
	parallel.Stage, recheck.Arguments = 1, a.Arguments
	next.Turn, next.Stage, unordered.Stage, later.Turn = 2, 1, 0, 2
	first := creatorToolCall{"first", a.Name, a.Arguments, "fixture-alpha"}
	second := creatorToolCall{"second", b.Name, b.Arguments, "fixture-beta"}
	last := creatorToolCall{"last", c.Name, c.Arguments, "fixture-gamma"}
	again := creatorToolCall{"again", a.Name, a.Arguments, "fixture-gamma"}
	early := creatorToolCall{"early", b.Name, b.Arguments, "no_matching_fixture"}
	raced := creatorToolCall{"raced", c.Name, c.Arguments, "no_matching_fixture"}
	batch := func(calls ...creatorToolCall) creatorToolStep { return creatorToolStep{calls: calls} }
	mid, done := creatorToolStep{text: "next"}, creatorToolStep{text: "done"}
	pair := []wire.AgentToolFixture{a, b}
	fanIn := []wire.AgentToolFixture{a, parallel, c}
	mixed := []wire.AgentToolFixture{unordered, next, later}
	for _, tc := range []struct {
		id       string
		fixtures []wire.AgentToolFixture
		steps    []creatorToolStep
		pass     bool
	}{
		{"ordered", pair, []creatorToolStep{batch(first), batch(second), done}, true},
		{"same-batch", pair, []creatorToolStep{batch(first, early), done}, false},
		{"reversed", pair, []creatorToolStep{batch(early), batch(first), done}, false},
		{"premature-retry", pair, []creatorToolStep{batch(first, early), batch(second), done}, false},
		{"parallel", fanIn, []creatorToolStep{batch(second, first), batch(last), done}, true},
		{"incomplete", fanIn, []creatorToolStep{batch(first), batch(raced), batch(second), done}, false},
		{"partial", fanIn, []creatorToolStep{batch(first), batch(second, raced), done}, false},
		{"split", fanIn, []creatorToolStep{batch(first), batch(second), batch(last), done}, true},
		{"recheck", []wire.AgentToolFixture{a, recheck}, []creatorToolStep{batch(first), batch(again), done}, true},
		{"reset", []wire.AgentToolFixture{a, b, next}, []creatorToolStep{batch(first), mid, batch(last), done}, false},
		{"mixed", mixed, []creatorToolStep{batch(first), mid, batch(last), batch(second), done}, true},
		{"mixed-race", mixed, []creatorToolStep{batch(first), mid, batch(last, early), done}, false},
	} {
		t.Run(tc.id, func(t *testing.T) {
			test := wire.AgentSuiteCase{ID: tc.id, Prompt: "private-question-" + tc.id, Answer: done.text,
				Correction: "private-correction", ToolCalls: tc.fixtures}
			if tc.fixtures[len(tc.fixtures)-1].Turn == 2 {
				test.Followups = []string{"private-followup-" + tc.id}
			}
			suite, err := (wire.AgentSuiteInput{OperationID: "eval", Cases: []wire.AgentSuiteCase{test}}).Normalized()
			if err != nil {
				t.Fatal(err)
			}
			rows, err := suite.TargetedCases()
			if err != nil {
				t.Fatal(err)
			}
			var selected eval.Case
			if err := json.Unmarshal(rows[0], &selected); err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			model := creatorToolModel(t, []creatorToolCase{{test: test, steps: tc.steps}}, &calls, remote.URL)
			opts := agenteval.WithAgent(TrialOptions{DefaultModel: "trial-model", Chat: model.chatFor}, &snap, nil, func(ctx context.Context) error { return ctx.Err() }, nil)
			driver, err := NewTrialDriver(agenteval.CreatorOptions(opts, nil, quota.Limits{}, nil))
			if err != nil {
				t.Fatal(err)
			}
			request := eval.EpisodeRequest{AgentTarget: eval.AgentTarget{AgentID: agent, AgentVersion: 1},
				CaseID: selected.ID, Category: selected.Category, Input: selected.Input}
			out, err := driver.RunEpisode(t.Context(), request)
			if err != nil || int(calls.Load()) != len(tc.steps) || string(out.Output) != `"done"` {
				t.Fatalf("steps=%d output=%s err=%v", calls.Load(), out.Output, err)
			}
			premature := 0
			for _, step := range tc.steps {
				for _, call := range step.calls {
					if call == early || call == raced {
						premature++
					}
				}
			}
			checkStagedReceipts(t, test, tc.steps, out.Trace, premature)
			grade, err := (graders.Pipeline{}).GradeEpisode(t.Context(), selected, out)
			fixture, measured := grade.Criteria["fixture_calls"]
			wantFixture := 0.0
			if tc.pass {
				wantFixture = 1
			}
			if err != nil || grade.Passed != tc.pass || grade.Criteria["outcome"] != 1 || !measured || fixture != wantFixture {
				t.Fatalf("want pass=%v, got %+v (%v)", tc.pass, grade, err)
			}
			order, graded := grade.Criteria["fixture_order"]
			r := wire.AgentEvalCaseResult{ID: tc.id, Status: "FAILED"}
			if tc.pass {
				r.Status = "PASSED"
			}
			if !graded || (order == 1) != (premature == 0) || !recordFixtureCounts(&r, test, out.Trace) ||
				!recordCreatorGrade(&r, test, &grade, done.text) || !agenteval.ValidCreatorChecks(test, r) ||
				r.ToolCallsPremature == nil || *r.ToolCallsPremature != premature {
				t.Fatalf("incorrect staged report %+v, want %d premature calls", r, premature)
			}
			if tc.id == "ordered" {
				// A narrower replacement worker might retain both correct tools
				// while hiding the distractor. That trial would be incomparable.
				driver.Options.Profiles.Primary.Tools = []string{a.Name, b.Name}
				if _, err := driver.RunEpisode(t.Context(), request); !errors.Is(err, api.ErrUnauthorizedForAgent) || int(calls.Load()) != len(tc.steps) {
					t.Fatalf("filtered tool catalog reached inference: %v", err)
				}
			}
		})
	}
	if contacted.Load() != 0 {
		t.Error("staged replay reached the business service")
	}
}

func checkStagedReceipts(t *testing.T, test wire.AgentSuiteCase, steps []creatorToolStep, trace eval.Trajectory, premature int) {
	t.Helper()
	// Match by call ID, since executions within a model step may finish in
	// either order. The model script specifies exactly which results it earned.
	want := make(map[string]eval.ToolObservation)
	counts := eval.ToolFixtureObservation{Expected: len(test.ToolCalls), Offered: 3, Premature: &premature}
	for i, step := range steps {
		counts.Observed += len(step.calls)
		for _, call := range step.calls {
			if call.result == "no_matching_fixture" {
				continue
			}
			for j, f := range test.ToolCalls {
				if strings.Contains(f.Result, call.result) {
					want[call.id] = eval.ToolObservation{Step: i + 1, Name: call.name, CallID: call.id, FixtureIndex: j + 1}
				}
			}
			counts.Matched++
		}
	}
	got := make(map[string]eval.ToolObservation)
	n, turn, summaries := 0, 1, 0
	for _, e := range trace {
		if strings.Contains(string(e.Data), "fixture-") || strings.Contains(string(e.Data), "private-id") {
			t.Fatal("synthetic fixture content in execution trace")
		}
		switch e.Type {
		case eval.ModelStepEvent:
			var step eval.ModelStepObservation
			if json.Unmarshal(e.Data, &step) != nil || n >= len(steps) || step.Step != n+1 || step.FixtureTurn != turn {
				t.Fatalf("unexpected model step %d on turn %d: %s", n+1, turn, e.Data)
			}
			if steps[n].text != "" {
				turn++
			}
			n++
		case eval.ToolExecutedEvent:
			var receipt eval.ToolObservation
			if json.Unmarshal(e.Data, &receipt) != nil || got[receipt.CallID].CallID != "" {
				t.Fatalf("invalid or duplicate receipt %s", e.Data)
			}
			got[receipt.CallID] = receipt
		case eval.ToolFixtureEvent:
			var summary eval.ToolFixtureObservation
			if json.Unmarshal(e.Data, &summary) != nil || !reflect.DeepEqual(summary, counts) {
				t.Fatalf("summary %+v, want %+v", summary, counts)
			}
			summaries++
		}
	}
	if n != len(steps) || summaries != 1 || !maps.Equal(got, want) {
		t.Fatalf("steps=%d summaries=%d receipts=%v, want %v", n, summaries, got, want)
	}
}

func TestStagedReportsRequireMeasuredOrder(t *testing.T) {
	test := wire.AgentSuiteCase{ToolCalls: []wire.AgentToolFixture{{Stage: 1}, {Stage: 2}}}
	minus, zero, one, two := -1, 0, 1, 2
	r := wire.AgentEvalCaseResult{Status: "FAILED", ErrorCode: "tool_calls_mismatch",
		ToolCallsExpected: &two, ToolCallsObserved: 2, ToolCallsMatched: 1}
	for _, n := range []*int{nil, &minus, &zero, &one, &two} {
		r.ToolCallsPremature = n
		if agenteval.ValidCreatorChecks(test, r) != (n == &zero || n == &one) {
			t.Fatal("missing, negative or inflated count was confused with a valid measurement")
		}
	}
	r.ToolCallsPremature = &one
	for _, order := range []map[string]float64{
		{"outcome": 1, "fixture_calls": 0},
		{"outcome": 1, "fixture_calls": 0, "fixture_order": 1},
		{"outcome": 1, "fixture_calls": 0, "fixture_order": .5},
	} {
		if recordCreatorGrade(&r, test, &eval.Grade{Criteria: order}, "") {
			t.Fatal("inconsistent premature measurement was accepted")
		}
	}
	r.Status, r.ErrorCode = "ERROR", "trial_failed"
	if agenteval.ValidCreatorChecks(test, r) {
		t.Fatal("interrupted stage trial retained counters")
	}
	r.Status, r.ErrorCode = "FAILED", "tool_calls_mismatch"
	test.ToolCalls[1].Stage = 1
	if agenteval.ValidCreatorChecks(test, r) {
		t.Fatal("first stage cannot be premature")
	}
	test.ToolCalls[0].Stage, test.ToolCalls[1].Stage = 0, 0
	r.ToolCallsPremature = &zero
	if agenteval.ValidCreatorChecks(test, r) {
		t.Fatal("unordered legacy case reported a staged measurement")
	}
}
