package swarm

import (
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestRequestTopoWavesAndValidation(t *testing.T) {
	req := Request{
		Policy:     "ALL",
		TimeoutSec: 60,
		Tasks: []Task{
			{Key: "synth", Agent: "researcher", Prompt: "synthesize", MaxTokens: 1000, DependsOn: []string{"fetch_a", "fetch_b"}},
			{Key: "fetch_a", Agent: "researcher", Prompt: "a", MaxTokens: 1000},
			{Key: "fetch_b", Agent: "researcher", Prompt: "b", MaxTokens: 1000, DependsOn: []string{"fetch_a"}},
		},
	}
	if err := req.Validate(8); err != nil {
		t.Fatalf("valid DAG rejected: %v", err)
	}
	waves, err := req.TopoWaves()
	if err != nil {
		t.Fatal(err)
	}
	if len(waves) != 3 || waves[0][0] != 1 || waves[1][0] != 2 || waves[2][0] != 0 {
		t.Fatalf("unexpected topological waves: %v", waves)
	}

	// Cycle detection
	cyclic := Request{
		Policy:     "ALL",
		TimeoutSec: 60,
		Tasks: []Task{
			{Key: "a", Agent: "researcher", Prompt: "a", MaxTokens: 1000, DependsOn: []string{"b"}},
			{Key: "b", Agent: "researcher", Prompt: "b", MaxTokens: 1000, DependsOn: []string{"a"}},
		},
	}
	if err := cyclic.Validate(8); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for cycle, got %v", err)
	}

	// Unknown dependency
	unknown := Request{
		Policy:     "ALL",
		TimeoutSec: 60,
		Tasks: []Task{
			{Key: "a", Agent: "researcher", Prompt: "a", MaxTokens: 1000, DependsOn: []string{"missing"}},
		},
	}
	if err := unknown.Validate(8); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for unknown dep, got %v", err)
	}
}

func TestStructuredSummaryBounds(t *testing.T) {
	text := strings.Repeat("evidence ", 200)
	got := StructuredSummary(text, "artifact://s1/a1", int64(len(text)), 512)
	if len(got) > 512 || !strings.Contains(got, "detail_uri=artifact://s1/a1") {
		t.Fatalf("unexpected structured summary (len=%d): %q", len(got), got)
	}
}
