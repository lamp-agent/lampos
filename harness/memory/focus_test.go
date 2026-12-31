package memory

import (
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness"
)

func TestEntityExpansionDoesNotOutrankSpecifiedAttribute(t *testing.T) {
	project := rankedMemory{Memory: harness.Memory{ID: "p", Fact: "Sorrel uses a shared on-call rotation."}, rrf: 2 * reciprocalRank(1), ppr: 1}
	address := rankedMemory{Memory: harness.Memory{ID: "a", Fact: "Sorrel warehouse relocated to Edinburgh."}, rrf: reciprocalRank(2)}
	graph := rankedMemory{Memory: harness.Memory{ID: "g", Fact: "Kai manages the depot.", Kind: harness.MemoryGraph}, rrf: reciprocalRank(3)}
	steps := rankedMemory{Memory: harness.Memory{ID: "s", Fact: "Use the Sorrel intake form.", Kind: harness.MemoryProcedural}, rrf: reciprocalRank(4)}
	q := Query{Text: "Where is the Sorrel warehouse?", Limit: 8}
	results := mergeRecall(t.Context(), []rankedMemory{project, address, steps}, []rankedMemory{graph}, q)
	if len(results) != 3 || results[0].ID != "a" || slices.ContainsFunc(results, func(r rankedMemory) bool { return r.ID == "p" }) {
		t.Fatalf("complete topic lost to incidental project mention: %#v", results)
	}
	q.Text = "Who owns the Sorrel warehouse?"
	results = mergeRecall(t.Context(), []rankedMemory{project, address}, nil, q)
	if len(results) != 2 || results[0].ID != "a" {
		t.Fatal("partial answers must remain available, with stronger mention first")
	}
	for _, other := range []Query{
		{Text: "Sorrel warehouse", Embedding: []float32{1}},
		{Text: "Sorrel warehouse", IncludeSupersededHistory: true},
		{Text: "Sorrel warehouse", GraphText: "other terms"},
		{Text: "Sorrel, warehouse"},
		{Text: "Sorrel"},
		{Text: "Sorrel and warehouse"},
	} {
		if got := focusMatches([]rankedMemory{project, address}, other); len(got) != 2 {
			t.Fatalf("narrowed broad query %+v", other)
		}
	}
	if got := boundedTerms("The Who"); !slices.Equal(got, []string{"the", "who"}) {
		t.Fatalf("literal name was changed: %v", got)
	}
}

func TestHistoryCollapsesOnlyEquivalentLiveGraphProjection(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	src := rankedMemory{Memory: harness.Memory{ID: "src", Fact: "Lena manages freight.", ValidFrom: now, IngestedAt: &now}}
	edge := src
	edge.ID, edge.sourceID, edge.Kind = "edge", "src", harness.MemoryGraph
	q := Query{Text: "Lena", IncludeSupersededHistory: true, Limit: 8}
	check := func(want int) {
		t.Helper()
		if got := mergeRecall(t.Context(), []rankedMemory{src}, []rankedMemory{edge}, q); len(got) != want {
			t.Fatalf("expected %d versions, got %d", want, len(got))
		}
	}
	check(1)
	edge.ValidFrom = now.Add(-24 * time.Hour)
	check(2)
	edge.ValidFrom = now
	edge.ValidTo = &now
	check(2)
	edge.ValidTo = nil
	edge.InvalidatedAt = &now
	check(2)
	edge.InvalidatedAt = nil
	src.SupersededAt = &now
	check(2)
}

func TestAuthorizedAliasOnlySupportsLocalRank(t *testing.T) {
	callee := rankedMemory{Memory: harness.Memory{ID: "f", Fact: "Lars ships Fir bundles."}, rrf: reciprocalRank(2)}
	namesake := rankedMemory{Memory: harness.Memory{ID: "g", Fact: "Lin ships Yew bundles."}, rrf: reciprocalRank(3)}
	distractor := rankedMemory{Memory: harness.Memory{ID: "h", Fact: "Fir stores its docs in Oslo."}, rrf: reciprocalRank(1)}
	edges := []rankedMemory{
		{Memory: callee.Memory, aliases: "松鼠", sourceID: "f", ppr: .5},
		{Memory: namesake.Memory, aliases: "松鼠", sourceID: "g", ppr: .5},
	}
	hits := mergeRecall(t.Context(), []rankedMemory{callee, namesake, distractor}, edges, Query{Text: "Fir 松鼠", Limit: 8})
	if len(hits) != 1 || hits[0].Memory.Fact != callee.Fact || hits[0].ID != "f" {
		t.Fatal("alias was ignored or exposed in the result")
	}
	hits = mergeRecall(t.Context(), []rankedMemory{callee, namesake}, edges, Query{Text: "松鼠", Limit: 8})
	if len(hits) != 2 {
		t.Fatal("ambiguous alias arbitrarily chose one person")
	}
}
