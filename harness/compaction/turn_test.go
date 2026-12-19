package compaction

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

func TestCompactActiveTurnPreservesSourcesAndSteering(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := strings.Repeat("evidence ", 500)
	turn := []providers.Message{
		{Role: api.User, Parts: []providers.Part{{Text: "compare"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "a", Name: "search", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "a", Parts: []providers.Part{{Text: raw}}, UntrustedSource: "web"},
		{Role: api.User, ContinuesTurn: true, Parts: []providers.Part{{Text: "include costs"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "b", Name: "read", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "b", Parts: []providers.Part{{Text: raw}}, TrustLevel: api.UntrustedExternal},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "c", Name: "inspect", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "c", Parts: []providers.Part{{Text: "recent"}}, UntrustedSource: "files"},
	}
	offload := func(_ context.Context, result string) (string, error) {
		if result != raw {
			t.Fatal("offloader did not receive the original result")
		}
		return "artifact://full", nil
	}
	const budget = 700
	out, ok := CompactActiveTurn(ctx, turn, budget, offload)
	if !ok || len(out) != 5 || EstimateMessages(out) > budget {
		t.Fatalf("compaction failed, got %d messages", len(out))
	}
	if !reflect.DeepEqual(out[0], turn[0]) || !reflect.DeepEqual(out[2], turn[3]) || !reflect.DeepEqual(out[3:], turn[6:]) {
		t.Fatal("compaction changed the opening, steering or most recent batch")
	}
	ledger := out[1]
	if ledger.Role != api.User || !ledger.ContinuesTurn || ledger.UntrustedSource != "web,external" || ledger.TrustLevel != api.UntrustedExternal {
		t.Fatalf("lost checkpoint provenance: %+v", ledger)
	}
	text := ledger.Parts[0].Text
	if !strings.Contains(text, ifc.Snapshot(ctx).BoundaryNonce) || strings.Count(text, "artifact://full") != 2 {
		t.Fatalf("lost IFC boundary or artifact references: %s", text)
	}
}

func TestTrimLatestOutputPreservesOriginalAndBoundary(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := strings.Repeat("x", 4096)
	turn := []providers.Message{
		{Role: api.User, Parts: []providers.Part{{Text: "inspect"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "a", Name: "read", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "a", Parts: []providers.Part{{Text: raw}}, UntrustedSource: "files", TrustLevel: api.UntrustedExternal},
	}
	out, ok := CompactActiveTurn(ctx, turn, 400, nil)
	if !ok || len(out) != 3 || turn[2].Parts[0].Text != raw {
		t.Fatal("trimming must preserve the original input and the latest tool batch")
	}
	want := ifc.Wrap(ctx, "files", raw[:384]+"...")
	if out[2].UntrustedSource != "files" || out[2].TrustLevel != api.UntrustedExternal || out[2].Parts[0].Text != want {
		t.Fatal("trimmed tool output lost provenance")
	}
}
