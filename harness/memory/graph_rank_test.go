package memory

import (
	"strconv"
	"testing"

	"github.com/lamp-agent/lampos/harness"
)

func BenchmarkGraphPageRank(b *testing.B) {
	edges := make([]graphEdge, maxGraphEdges)
	for i := range edges {
		a, z := i%maxGraphNodes, (i+1+i/maxGraphNodes)%maxGraphNodes
		edges[i] = graphEdge{
			memory: harness.Memory{ID: strconv.Itoa(i)}, sourceID: strconv.Itoa(a), targetID: strconv.Itoa(z),
			weight: 1, sourceWeight: 1, targetWeight: 1, sourceSeed: a == 0, targetSeed: z == 0,
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if ranked := rankGraph(edges); len(ranked) == 0 {
			b.Fatal("no graph facts ranked")
		}
	}
}
