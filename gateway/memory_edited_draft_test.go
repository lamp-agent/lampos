package gateway

import (
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness"
)

// The two questions share eight words. Only the city selects the right
// record. Inspect the first model request, before search_memory can help.
func TestMemoryEditedDraftUsesFinalQuestion(t *testing.T) {
	c := &qualityCorpus{memoryQualityFixture: newQualityFixture(t), sessions: map[string]bool{}}
	const agent = "navigator"
	old := c.save(qualityFact{agent: agent, scope: harness.UserGlobal, text: "Valencia: 12 July."})
	current := c.save(qualityFact{agent: agent, scope: harness.UserGlobal, text: "Seville: 15 July."})
	const draft = "What was the date of our meeting in Valencia?"
	const final = "What was the date of our meeting in Seville?"
	ask := func(session string) qualityTurn {
		return c.turn(agent, session, final, "search_memory", map[string]string{"query": "Seville"})
	}
	cold := ask("")
	if !slices.Equal(cold.notes, []string{current.Fact}) {
		t.Fatalf("cold answer contains the wrong evidence: %v", cold.notes)
	}
	c.prewarm(cold.session, draft, old)
	before := c.observed.hits.Load()
	edited := ask(cold.session)
	if !slices.Equal(edited.notes, cold.notes) || strings.Contains(edited.wire, old.Fact) || c.observed.hits.Load() != before {
		t.Fatalf("earlier draft changed the submitted question: cold=%v warm=%v hits=%d", cold.notes, edited.notes, c.observed.hits.Load()-before)
	}
	c.prewarm(cold.session, final, current)
	same := ask(cold.session)
	if !slices.Equal(same.notes, cold.notes) || c.observed.hits.Load() == before {
		t.Fatal("an unchanged draft must reuse the right ranking")
	}
}
