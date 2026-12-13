package mutator

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/providers"
)

func TestBusinessFeedbackAtArchitectBoundary(t *testing.T) {
	valid := map[string]int{"incorrect_answer": 2, "wrong_tool": 1, "missed_context": 1, "incomplete_task": 1, "slow_response": 1}
	for _, tc := range []struct {
		name    string
		count   int
		reasons map[string]int
		reject  bool
	}{
		{"personal", 0, nil, false},
		{"unclassified", 3, nil, false},
		{"mixed", 7, valid, false},
		{"reviewed event decisions", 3, map[string]int{"false_positive": 1, "false_negative": 2}, false},
		{"published with wrong content", 2, map[string]int{"incorrect_briefing": 1, "incorrect_answer": 1}, false},
		{"overlapping votes", 1, map[string]int{"incorrect_briefing": 1, "false_positive": 1}, true},
		{"more decisions than batches", 2, map[string]int{"false_positive": 1, "false_negative": 2}, true},
		{"no votes", 0, map[string]int{"wrong_tool": 1}, true},
		{"more than votes", 5, valid, true},
		{"unknown key", 3, map[string]int{"private-customer": 1}, true},
		{"bad capitalization", 3, map[string]int{"Wrong_Tool": 1}, true},
		{"zero", 1, map[string]int{"wrong_tool": 0}, true},
		{"negative", 1, map[string]int{"wrong_tool": -1}, true},
		{"out of range", 65, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := seed(t)
			q.Inputs = []json.RawMessage{json.RawMessage(`{"prompt":"Format a summary","business_feedback_reasons":{"private-customer":1},"business_feedback_count":16}`)}
			q.BusinessFeedbackCount, q.BusinessFeedbackReasons = tc.count, tc.reasons
			a := &actor{reply: `{"diagnosis":"Check formatting.","proposals":[{"prompt_append":"Use headings."},{"prompt_append":"Prefer a list."}]}`}
			resolves := 0
			s := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { resolves++; return a, nil }}
			_, err := s.Synthesize(t.Context(), q)
			if tc.reject {
				if !errors.Is(err, api.ErrInvalid) || resolves != 0 || len(a.request.Messages) != 0 {
					t.Fatal("invalid classification reached provider", err)
				}
				return
			}
			if err != nil || len(a.request.Messages) != 2 {
				t.Fatal("synthesis", err)
			}
			system, raw := a.request.Messages[0].Parts[0].Text, a.request.Messages[1].Parts[0].Text
			var in struct {
				Count    *int           `json:"business_feedback_count"`
				Reasons  map[string]int `json:"business_feedback_reasons"`
				Personal map[string]int `json:"signal_counts"`
			}
			if json.Unmarshal([]byte(raw), &in) != nil || strings.Contains(raw, "private-customer") || len(in.Personal) != 0 ||
				(in.Count != nil) != (tc.count > 0) || in.Count != nil && *in.Count != tc.count || !maps.Equal(in.Reasons, tc.reasons) ||
				strings.Contains(raw, "business_feedback_reasons") != (len(tc.reasons) > 0) ||
				strings.Contains(system, "hypotheses to verify") != (tc.count > 0) || tc.count > 0 && !strings.Contains(system, "never grant access") {
				t.Fatal("misattributed votes or unsafe architect instructions")
			}
		})
	}
}

func TestArchitectSeparatesBriefingContentFromDecisionsAndChat(t *testing.T) {
	q := seed(t)
	q.Generation, q.Policy.MaxGenerations = 2, 2
	q.BusinessFeedbackCount = 1
	q.BusinessFeedbackReasons = map[string]int{"incorrect_briefing": 1}
	q.Inputs = append(q.Inputs,
		json.RawMessage(`{"prompt":"Report delivery updates","synthetic_event":"{}","human_correction":"private-text","expected":"private-label","history":[{"role":"user","text":"private-history"}]}`),
		json.RawMessage(`{"prompt":"Report order updates","synthetic_event":"{}"}`))
	row := wire.TrainingSample{Index: 2, Before: 3, After: 2, EventDecisionFailures: &[2]int{1, 1}, BriefingContentFailures: &[2]int{2, 0}}
	m := &wire.TrainingMeasurement{K: 3, Cases: 3, Samples: []wire.TrainingSample{
		row, {Index: 3, Before: 1, EventDecisionFailures: &[2]int{1, 0}, BriefingContentFailures: &[2]int{}},
	}}
	q.Iteration = []wire.TrainingFeedback{{Ordinal: 1, Measurement: m}}
	a := &actor{reply: `{"diagnosis":"Check the facts.","proposals":[{"prompt_append":"Verify dates."},{"prompt_append":"Verify quantities."}]}`}
	resolves := 0
	s := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { resolves++; return a, nil }}
	if _, err := s.Synthesize(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	system, payload := a.request.Messages[0].Parts[0].Text, a.request.Messages[1].Parts[0].Text
	if !strings.Contains(system, "incorrect_briefing") || !strings.Contains(system, "exclude decision errors") ||
		!strings.Contains(payload, `"briefing_content_failures":[2,0]`) || !strings.Contains(payload, `"briefing_content_failures":[0,0]`) ||
		!strings.Contains(payload, `"event_decision_failures":[1,1]`) {
		t.Fatal("missing content counts or decision separation")
	}
	for _, key := range []string{"private-", "briefing_gate", "training_content_v4", "final_answer_failures", "incorrect_answer", "json_schema_failures"} {
		if strings.Contains(payload, key) {
			t.Fatal("private or unrelated evidence entered synthesis", key)
		}
	}
	for _, change := range []func(*wire.TrainingSample){
		func(s *wire.TrainingSample) { s.Index = 1 },
		func(s *wire.TrainingSample) { s.EventDecisionFailures = nil },
		func(s *wire.TrainingSample) { s.BriefingContentFailures = nil },
		func(s *wire.TrainingSample) { s.BriefingContentFailures = &[2]int{3, 0} },
		func(s *wire.TrainingSample) { s.BriefingContentFailures = &[2]int{0, 2} },
		func(s *wire.TrainingSample) { s.BriefingContentFailures = &[2]int{0, -1} },
		func(s *wire.TrainingSample) { s.FinalAnswerFailures = &[2]int{} },
		func(s *wire.TrainingSample) { s.JSONSchemaFailures = &[2]int{} },
	} {
		m.Samples[0] = row
		change(&m.Samples[0])
		if _, err := s.Synthesize(t.Context(), q); !errors.Is(err, api.ErrInvalid) || resolves != 1 {
			t.Fatal("misattributed briefing feedback reached synthesis", err)
		}
	}
	m.Samples[0] = row
	q.BusinessFeedbackReasons = map[string]int{"false_negative": 1}
	if _, err := s.Synthesize(t.Context(), q); !errors.Is(err, api.ErrInvalid) || resolves != 1 {
		t.Fatal("legacy campaign invented content measurements", err)
	}
}
