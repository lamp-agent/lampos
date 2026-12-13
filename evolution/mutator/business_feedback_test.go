package mutator

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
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
