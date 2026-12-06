package specialists

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestReferenceBaselineAndPublicBoundary(t *testing.T) {
	scores, err := Run(t.Context(), "all", Reference)
	if err != nil || len(scores) != 5 {
		t.Fatal(scores, err)
	}
	total := 0
	for _, s := range scores {
		total += s.Cases
		if s.Cases < 4 || !s.Meets(DefaultThresholds(s.AgentID)) || s.Precision != 1 || s.Recall != 1 {
			t.Fatalf("failed full-strength slice %+v", s)
		}
	}
	if total != 23 {
		t.Fatal("update the independently counted corpus size", total)
	}
	tasks, err := Tasks("all")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(tasks)
	if strings.Contains(string(b), `"gold":`) {
		t.Fatal("public export includes sealed oracle")
	}
	d, _ := Digest("all")
	tasks[0].Input[0] = '!'
	d2, _ := Digest("all")
	if d2 != d || len(d) != 64 {
		t.Fatal("mutable public inputs corrupted corpus identity")
	}
	if _, err = Tasks("sys.unknown"); err == nil {
		t.Fatal("invalid specialist accepted")
	}
}
func withOutput(v any) Answer { b, _ := json.Marshal(v); return Answer{Output: b} }

func TestIndependentGradingRejectsBadEvidence(t *testing.T) {
	tests := []struct {
		name, agent, id string
		mutate          func(Answer) Answer
	}{
		{"one corroboration missing", researcher, "coastal-atlas", func(a Answer) Answer {
			var s synthesis
			_ = json.Unmarshal(a.Output, &s)
			s.Citations = s.Citations[:len(s.Citations)-1]
			return withOutput(s)
		}},
		{"fabricated source", researcher, "archive-lineage", func(a Answer) Answer {
			var s synthesis
			_ = json.Unmarshal(a.Output, &s)
			s.Citations[0] = "https://made-up.example"
			return withOutput(s)
		}},
		{"incorrect claim accepted", verifier, "museum-growth", func(a Answer) Answer {
			return withOutput(verdicts{[]string{"VERIFIED", "VERIFIED", "UNSUPPORTED_HALLUCINATION"}})
		}},
		{"wrong defect category", verifier, "museum-growth", func(a Answer) Answer {
			return withOutput(verdicts{[]string{"UNSUPPORTED_HALLUCINATION", "VERIFIED", "CONTRADICTED"}})
		}},
		{"true claim flagged", verifier, "ledger-control", func(a Answer) Answer {
			return withOutput(verdicts{[]string{"CONTRADICTED", "VERIFIED", "VERIFIED", "VERIFIED"}})
		}},
		{"wrong line", reviewer, "bounded-page", func(a Answer) Answer { return withOutput(review{[]finding{{64, "off_by_one", "P1_HIGH"}}}) }},
		{"clean change blocked", reviewer, "clean-counter", func(a Answer) Answer { return withOutput(review{[]finding{{21, "race", "P0_BLOCKER"}}}) }},
		{"empty shape on clean control", reviewer, "clean-counter", func(a Answer) Answer { return withOutput(struct{}{}) }},
		{"undercost", planner, "two-city-arrivals", func(a Answer) Answer { var p plan; _ = json.Unmarshal(a.Output, &p); *p.Cost--; return withOutput(p) }},
		{"missing stop", planner, "last-admission", func(a Answer) Answer {
			var p plan
			_ = json.Unmarshal(a.Output, &p)
			p.Visits = p.Visits[1:]
			return withOutput(p)
		}},
		{"overlap", planner, "same-day-order", func(a Answer) Answer {
			var p plan
			_ = json.Unmarshal(a.Output, &p)
			p.Visits[1].Start = p.Visits[0].Start
			return withOutput(p)
		}},
		{"missing overnight charge", planner, "two-city-arrivals", func(a Answer) Answer {
			var p plan
			_ = json.Unmarshal(a.Output, &p)
			*p.Nights = 0
			return withOutput(p)
		}},
		{"empty feasible schedule", planner, "tight-ceiling", func(a Answer) Answer { return withOutput(plan{ptr(true), []visit{}, ptr(1), ptr(0)}) }},
		{"missing chart", analyst, "visit-durations", func(a Answer) Answer { a.Artifacts = nil; return a }},
		{"clipped chart", analyst, "visit-durations", func(a Answer) Answer {
			a.Artifacts["chart.svg"] = []byte(strings.ReplaceAll(string(a.Artifacts["chart.svg"]), "<rect ", "<rect x=\"1000\" "))
			return a
		}},
		{"incorrect chart geometry", analyst, "visit-durations", func(a Answer) Answer {
			a.Artifacts["chart.svg"] = []byte(strings.ReplaceAll(string(a.Artifacts["chart.svg"]), `width="100"`, `width="20"`))
			return a
		}},
		{"wrong aggregate", analyst, "max-readings", func(a Answer) Answer {
			var p analysisResult
			_ = json.Unmarshal(a.Output, &p)
			p.Values["roof"] = 0
			a.Output, _ = json.Marshal(p)
			return a
		}},
		{"counting null as zero", analyst, "quoted-labels", func(a Answer) Answer {
			var p analysisResult
			_ = json.Unmarshal(a.Output, &p)
			p.Nulls = ptr(0)
			a.Output, _ = json.Marshal(p)
			return a
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scores, err := Run(t.Context(), tc.agent, func(ctx context.Context, task Task) (Answer, error) {
				a, err := Reference(ctx, task)
				if err == nil && task.ID == tc.id {
					a = tc.mutate(a)
				}
				return a, err
			})
			if err != nil || len(scores) != 1 || scores[0].Meets(DefaultThresholds(tc.agent)) || !slices.Equal(scores[0].Failed, []string{tc.id}) {
				t.Fatalf("mutation failed to isolate error: %+v %v", scores, err)
			}
		})
	}
}

func TestTravelHardCeilingAndIndependentSchedule(t *testing.T) {
	tasks, _ := Tasks(planner)
	var in itinerary
	var row trial
	for _, tt := range tasks {
		if tt.ID == "tight-ceiling" {
			row = trial{tt, json.RawMessage(`{"feasible":false}`)}
			_ = json.Unmarshal(tt.Input, &in)
		}
	}
	in.Budget++
	row.task.Input, _ = json.Marshal(in)
	a, err := Reference(t.Context(), row.task)
	if err != nil {
		t.Fatal(err)
	}
	var schedule plan
	_ = json.Unmarshal(a.Output, &schedule)
	if !*schedule.Feasible || *schedule.Cost != in.Budget {
		t.Fatalf("incorrect exact boundary %+v", schedule)
	}
	row.gold = json.RawMessage(`{"feasible":true}`)
	if !row.evaluate(a).pass {
		t.Fatal("rejected a valid budget-equality solution")
	}
	in.Budget--
	row.task.Input, _ = json.Marshal(in)
	if row.evaluate(a).pass {
		t.Fatal("accepted an itinerary one cent above the hard ceiling")
	}
}

func TestMissingArtifactAndIncompleteResults(t *testing.T) {
	tasks, _ := Tasks(analyst)
	first := tasks[0]
	ref, err := Reference(t.Context(), first)
	if err != nil {
		t.Fatal(err)
	}
	var v analysisResult
	_ = json.Unmarshal(ref.Output, &v)
	v.Chart = string(ref.Artifacts["chart.svg"])
	rows, _ := load(analyst)
	if !rows[0].evaluate(withOutput(v)).pass {
		t.Fatal("valid inline SVG rejected")
	}
	empty := withOutput(v)
	empty.Artifacts = map[string][]byte{"chart.svg": []byte("<svg/>")}
	if rows[0].evaluate(empty).pass {
		t.Fatal("conflicting artifact accepted")
	}
	if decodeAnswer([]byte(`{"answer":"first","answer":"second"}`), &synthesis{}) {
		t.Fatal("duplicate answer key accepted")
	}
	if decodeAnswer([]byte(`{"findings":[{"line":1,"LINE":2,"kind":"race","severity":"P0_BLOCKER"}]}`), &review{}) {
		t.Fatal("accepted an ambiguous nested output field")
	}
	sentinel := errors.New("candidate unavailable")
	s, err := Run(t.Context(), researcher, func(context.Context, Task) (Answer, error) { return Answer{}, sentinel })
	if !errors.Is(err, sentinel) || len(s) != 0 {
		t.Fatal(s, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s, err = Run(ctx, planner, func(context.Context, Task) (Answer, error) { t.Fatal("called canceled solver"); return Answer{}, nil })
	if !errors.Is(err, context.Canceled) || len(s) != 0 {
		t.Fatal(s, err)
	}
}

func TestGradingInputCannotBeChangedBySolver(t *testing.T) {
	scores, err := Run(t.Context(), planner, func(ctx context.Context, task Task) (Answer, error) {
		a, e := Reference(ctx, task)
		// An attempted edit to the verifier's copy must have no effect.
		for i := range task.Input {
			task.Input[i] = ' '
		}
		return a, e
	})
	if err != nil || !scores[0].Meets(DefaultThresholds(planner)) {
		t.Fatal(fmt.Sprint(scores), err)
	}
}
