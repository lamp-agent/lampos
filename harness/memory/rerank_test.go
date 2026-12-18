package memory

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness"
)

type scoreBatch func(string, []string) ([]float64, error)

func (s scoreBatch) Rerank(_ context.Context, query string, docs []string) ([]float64, error) {
	return s(query, docs)
}

func TestHybridRerankSignalsBeforeLimit(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := &harness.MemoryRange{Axis: "valid", From: start, Until: start.Add(24 * time.Hour)}
	for _, signal := range []string{"vector", "entity", "graph", "time"} {
		t.Run(signal, func(t *testing.T) {
			a := rankedMemory{Memory: harness.Memory{ID: "a", Fact: "unrelated", ValidFrom: start}, rrf: reciprocalRank(1)}
			b := rankedMemory{Memory: harness.Memory{ID: "b", Fact: "other", ValidFrom: start}, rrf: reciprocalRank(2)}
			q := Query{Text: "上周二和老王讨论的PG分片方案", Limit: 1}
			var graph []rankedMemory
			switch signal {
			case "vector":
				b.vector = 0.95
			case "entity":
				b.Fact = "老王负责PG分片"
			case "graph":
				graph = []rankedMemory{{Memory: b.Memory, sourceID: b.ID, ppr: 0.5}}
			case "time":
				q.Range = window
				a.ValidFrom = start.Add(23 * time.Hour)
			}
			got := mergeRecall(t.Context(), []rankedMemory{a, b}, graph, q)
			if len(got) != 1 || got[0].ID != "b" {
				t.Fatal(got)
			}
		})
	}
	if spanCoverage([]string{"pg"}, "upgraded") != 0 {
		t.Fatal("Latin substring treated as an entity")
	}
}

func TestRerankOptionalModel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scores []float64
		err    error
		want   string
	}{
		{"model", []float64{0.1, 0.9}, nil, "b"},
		{"partial", []float64{0.1}, nil, "a"},
		{"invalid", []float64{0.1, math.NaN()}, nil, "a"},
		{"unavailable", nil, errors.New("offline"), "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			facts := []rankedMemory{{Memory: harness.Memory{ID: "b", Fact: "two"}}, {Memory: harness.Memory{ID: "a", Fact: "one"}}}
			const text = "Review 上周二的记录?"
			q := Query{Text: text, Limit: 1, Reranker: scoreBatch(func(query string, docs []string) ([]float64, error) {
				if query != text || !slices.Equal(docs, []string{"one", "two"}) {
					t.Fatalf("unexpected batch %q %q", query, docs)
				}
				return tc.scores, tc.err
			})}
			got := mergeRecall(t.Context(), facts, nil, q)
			if len(got) != 1 || got[0].ID != tc.want {
				t.Fatal(got)
			}
		})
	}
}
