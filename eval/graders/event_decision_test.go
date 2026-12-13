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

func eventCase(expected string) eval.Case {
	return eval.Case{
		ID: "brief", Grader: "trajectory", Expected: json.RawMessage(expected),
		Input: json.RawMessage(`{"event_payload":"{\"change\":\"updated\"}"}`),
	}
}

func eventReceipt(decision string) eval.Observation {
	return eval.Observe(time.Time{}, eval.EventDecisionEvent, eval.EventDecisionObservation{Decision: decision})
}

func TestEventDecisionGradesDeliveryAndContentSeparately(t *testing.T) {
	for _, tc := range []struct {
		name, grader, answer, decision, output string
		passed                                 bool
	}{
		{"suppress", "", "", "suppress", `""`, true},
		{"exact", "exact", "change received", "publish", `"CHANGE   received"`, true},
		{"contains", "contains", "deploy.ok", "publish", `"status deploy.ok now"`, true},
		{"json_equal", "json_equal", `{"count":1}`, "publish", `"{\"count\":1.0}"`, true},
		{"wrong content", "exact", "done", "publish", `"pending"`, false},
		{"missed", "exact", "done", "suppress", `""`, false},
		{"false alarm", "", "", "publish", `"suppress"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exercise the actual oracle generated for Creator and Arena.
			input := wire.AgentSuiteInput{OperationID: "publish", Cases: []wire.AgentSuiteCase{{
				ID: "brief", Prompt: "Summarize updates", EventPayload: `{"change":"updated"}`,
				Answer: tc.answer, Grader: tc.grader, ExpectSuppressed: tc.answer == "", MaxSteps: 1,
			}}}
			suite, err := input.Normalized()
			if err != nil {
				t.Fatal(err)
			}
			cases, err := suite.TargetedCases()
			var c eval.Case
			if err != nil || len(cases) != 1 || json.Unmarshal(cases[0], &c) != nil || c.Grader != "trajectory" {
				t.Fatal("invalid event case", err)
			}
			r := eval.EpisodeResult{Output: json.RawMessage(tc.output), Trace: eval.Trajectory{fixtureStep(1), eventReceipt(tc.decision)}}
			g, err := (Pipeline{}).GradeEpisode(t.Context(), c, r)
			want := eval.ProactiveOutcome{ExpectedActionable: tc.answer != "", Published: tc.decision == "publish"}
			if err != nil || g.Passed != tc.passed || g.Proactive == nil || *g.Proactive != want {
				t.Fatalf("grade=%+v, err=%v", g, err)
			}
			check, ok := g.Criteria["event_decision"]
			if !ok || check != 1 && check != 0 || (check == 1) != (want.ExpectedActionable == want.Published) || check == 0 && g.Score != 0 {
				t.Fatal(g)
			}
			if _, ok := g.Criteria["outcome"]; ok != want.ExpectedActionable {
				t.Fatal(g)
			}
		})
	}
}

func TestEventDecisionRequiresConsistentTerminalEvidence(t *testing.T) {
	step, publish, suppress := fixtureStep(1), eventReceipt("publish"), eventReceipt("suppress")
	c := eventCase(`{"invariants":{"event_decision":"suppress","max_steps":2}}`)
	for _, tc := range []struct {
		name, output string
		trace        eval.Trajectory
	}{
		{"missing", `""`, eval.Trajectory{step}},
		{"text cannot claim delivery", `"{\"decision\":\"publish\"}"`, eval.Trajectory{step}},
		{"duplicate", `""`, eval.Trajectory{step, suppress, suppress}},
		{"conflict", `""`, eval.Trajectory{step, suppress, publish}},
		{"unknown", `""`, eval.Trajectory{step, eventReceipt("ignore")}},
		{"extra fields", `""`, eval.Trajectory{step, observation(eval.EventDecisionEvent, `{"decision":"suppress","origin":"model"}`)}},
		{"duplicate key", `""`, eval.Trajectory{step, observation(eval.EventDecisionEvent, `{"decision":"publish","decision":"suppress"}`)}},
		{"null", `null`, eval.Trajectory{step, suppress}},
		{"missing output", "", eval.Trajectory{step, suppress}},
		{"published empty", `""`, eval.Trajectory{step, publish}},
		{"published whitespace", `"  "`, eval.Trajectory{step, publish}},
		{"suppressed whitespace", `" "`, eval.Trajectory{step, suppress}},
		{"suppressed with message", `"private text"`, eval.Trajectory{step, suppress}},
		{"missing step", `""`, eval.Trajectory{suppress}},
		{"duplicate step", `""`, eval.Trajectory{step, step, suppress}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := (Pipeline{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Trace: tc.trace, Output: json.RawMessage(tc.output)})
			if !errors.Is(err, api.ErrInvalid) || g.Passed || g.Proactive != nil || g.Criteria != nil {
				t.Fatal(g, err)
			}
		})
	}
}

func TestEventDecisionRequiresValidCase(t *testing.T) {
	r := eval.EpisodeResult{Output: json.RawMessage(`""`), Trace: eval.Trajectory{fixtureStep(1), eventReceipt("suppress")}}
	reject := func(c eval.Case) {
		t.Helper()
		if _, err := (Pipeline{}).GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("expected invalid event case, got %v", err)
		}
	}
	for _, expected := range []string{
		`{"invariants":{"event_decision":"ignore"}}`,
		`{"invariants":{"event_decision":null,"max_steps":1}}`,
		`{"invariants":{"event_decision":""}}`,
		`{"invariants":{"event_decision":"publish"}}`,
		`{"invariants":{"event_decision":"suppress"},"answer":""}`,
		`{"invariants":{"event_decision":"suppress"},"pattern":".*"}`,
	} {
		reject(eventCase(expected))
	}
	c := eventCase(`{"invariants":{"event_decision":"suppress"}}`)
	for _, input := range []string{`{}`, `{"event_payload":{}}`, `{"event_payload":"bad"}`, `{"event_payload":"[]"}`, `{"event_payload":"null"}`, `{"event_payload":"{\"id\":1,\"id\":2}"}`} {
		c.Input = json.RawMessage(input)
		reject(c)
	}
}

func TestEventDecisionStepLimitAndComposite(t *testing.T) {
	p := Pipeline{}
	c := eventCase(`{"invariants":{"event_decision":"suppress","max_steps":1}}`)
	r := eval.EpisodeResult{Output: json.RawMessage(`""`), Trace: eval.Trajectory{fixtureStep(1), fixtureStep(2), eventReceipt("suppress")}}
	g, err := p.GradeEpisode(t.Context(), c, r)
	if err != nil || g.Passed || g.Criteria["event_decision"] != 1 || g.Criteria["max_steps"] != 0 {
		t.Fatal(g, err)
	}
	steps := int64(1)
	r.Metrics.LLMSteps = &steps
	if _, err := p.GradeEpisode(t.Context(), c, r); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted inconsistent model step count", err)
	}
	c = eventCase(`{"threshold":0.1,"components":[
		{"name":"text","grader":"exact","expected":{"answer":"suppress"}},
		{"name":"delivery","grader":"trajectory","expected":{"invariants":{"event_decision":"suppress"}}}
	]}`)
	c.Grader = "composite"
	r = eval.EpisodeResult{Output: json.RawMessage(`"suppress"`), Trace: eval.Trajectory{fixtureStep(1), eventReceipt("publish")}}
	g, err = p.GradeEpisode(t.Context(), c, r)
	if err != nil || g.Passed || g.Score != 0 || g.Criteria["text"] != 1 || g.Proactive == nil || !g.Proactive.Published {
		t.Fatal(g, err)
	}
}
