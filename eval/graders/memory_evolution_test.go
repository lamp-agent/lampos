package graders

import (
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestMemoryEvolutionRequiresHistoricalLineageAndFreshRetrieval(t *testing.T) {
	old := eval.MemoryEvolutionFact{ID: "first", Content: "Lima", SourceSession: "initial", SourceStart: 1, SourceEnd: 1, Superseded: true, SupersededBy: "second"}
	current := eval.MemoryEvolutionFact{ID: "second", Content: "Porto", SourceSession: "correction", SourceStart: 1, SourceEnd: 1}
	c := eval.Case{Expected: json.RawMessage(`{"before":"Lima","after":"Porto"}`)}
	for _, tc := range []struct {
		name, criterion string
		change          func(*eval.MemoryEvolutionEvidence)
	}{
		{"observed", "", func(*eval.MemoryEvolutionEvidence) {}},
		{"stale prompt", "fresh_session_prompt", func(v *eval.MemoryEvolutionEvidence) { v.PromptFacts = append(v.PromptFacts, old.Content) }},
		{"stale outside retrieval block", "fresh_session_prompt", func(v *eval.MemoryEvolutionEvidence) { v.StaleFactInPrompt = true }},
		{"no actual query observation", "fresh_session_prompt", func(v *eval.MemoryEvolutionEvidence) { v.QueryPromptObserved = false }},
		{"missing correction pointer", "supersession_chain", func(v *eval.MemoryEvolutionEvidence) { v.History[0].SupersededBy = "" }},
		{"stale active row", "active_fact", func(v *eval.MemoryEvolutionEvidence) { v.Active = append(v.Active, old) }},
		{"self evidence", "source_intervals", func(v *eval.MemoryEvolutionEvidence) { v.QuerySession = current.SourceSession }},
		{"stale profile", "core_current", func(v *eval.MemoryEvolutionEvidence) { v.Core = []string{old.Content} }},
		{"dropped digest", "episodic_history", func(v *eval.MemoryEvolutionEvidence) { v.Digests = v.Digests[1:] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := eval.MemoryEvolutionEvidence{Core: []string{current.Content}, Digests: []string{old.Content, current.Content}, Active: []eval.MemoryEvolutionFact{current}, History: []eval.MemoryEvolutionFact{old, current}, PromptFacts: []string{current.Content}, QueryPromptObserved: true, QuerySession: "new-chat", Answer: current.Content}
			tc.change(&v)
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			g, err := (MemoryEvolutionGrader{}).GradeEpisode(t.Context(), c, eval.EpisodeResult{Output: b})
			if err != nil || g.Passed != (tc.criterion == "") {
				t.Fatalf("grade %+v error %v", g, err)
			}
			if tc.criterion != "" {
				score, ok := g.Criteria[tc.criterion]
				if !ok || score != 0 {
					t.Fatalf("unreported failure %s: %+v", tc.criterion, g)
				}
			}
		})
	}
}
