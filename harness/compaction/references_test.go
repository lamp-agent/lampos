package compaction

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

func referencedTurn(query string, early ...string) []providers.Message {
	turn := []providers.Message{{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []providers.Part{{Text: query}}}}
	for i := range len(early) + 32 {
		result := fmt.Sprintf(`{"other":"%s","step":%d}`, strings.Repeat("x", 140), i)
		if i < len(early) {
			result = early[i]
		}
		turn = append(turn, providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "reused", Name: "inspect", Arguments: `{"id":"private-argument"}`}}},
			providers.Message{Role: api.Tool, ToolCallID: "reused", Parts: []providers.Part{{Text: result}}})
	}
	return turn
}

func TestReferenceProjectionAuthority(t *testing.T) {
	const evidence = `{"id":"R-91","source":"critical  fact"}`
	const budget = 1800
	for _, c := range []struct {
		name, query   string
		trust         api.TrustLevel
		source        string
		granted, kept bool
	}{
		{"owner", "核查 R-91。", api.TrustedOwner, "", true, true},
		{"denied", "R-91", api.TrustedOwner, "", false, false},
		{"delegated", "R-91", api.TrustedSystem, "", true, false},
		{"unknown", "R-91", "", "", true, false},
		{"external", "R-91", api.UntrustedExternal, "mail", true, false},
		{"conflicting trust", "R-91", api.TrustedOwner, "external", true, false},
		{"partial", "R-9", api.TrustedOwner, "", true, false},
		{"case", "r-91", api.TrustedOwner, "", true, false},
		{"unnamed", "inspect", api.TrustedOwner, "", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			turn := referencedTurn(c.query, evidence, `{"id":"R-910","value":"near"}`)
			turn[0].TrustLevel, turn[0].UntrustedSource = c.trust, c.source
			turn[3].Parts = []providers.Part{{Text: "keep R-91"}}
			ctx := t.Context()
			old, ok := CompactActiveTurn(ctx, turn, budget, nil)
			if !ok {
				t.Fatal("old projection failed")
			}
			next, ok := CompactActiveTurnWithReferences(ctx, turn, budget, nil, func(name string) bool { return c.granted && name == "inspect" })
			if !ok || EstimateMessages(next) > EstimateMessages(old) || EstimateMessages(next) > budget {
				t.Fatal("expanded checkpointer budget")
			}
			text := JoinMessageText(next[1])
			if strings.Contains(text, evidence) != c.kept || strings.Contains(text, "private-argument") || strings.Contains(text, "near") {
				t.Fatalf("incorrect selection: %s", text)
			}
			if !c.kept && !reflect.DeepEqual(old, next) {
				t.Fatal("changed recency-only projection without authority")
			}
			if turn[2].Parts[0].Text != evidence || !reflect.DeepEqual(next[len(next)-6:], turn[len(turn)-6:]) {
				t.Fatal("modified canonical input or recent batches")
			}
		})
	}
}

func TestReferenceProjectionKeepsIFCAndNewest(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	const current = `{"id":"R-91","evidence":"current"}`
	const earlier = `{"id":"R-91","evidence":"old"}`
	turn := referencedTurn("R-91", earlier, current)
	turn[4].Parts[0].Text = ifc.Wrap(ctx, "web", current)
	turn[4].TrustLevel = api.UntrustedExternal
	turn[4].UntrustedSource = "web"
	turn[6].UntrustedSource = "email"
	granted := func(string) bool { return true }
	old, ok := CompactActiveTurn(ctx, turn, 1800, nil)
	if !ok {
		t.Fatal("old projection failed")
	}
	next, ok := CompactActiveTurnWithReferences(ctx, turn, 1800, nil, granted)
	if !ok || EstimateMessages(next) > EstimateMessages(old) {
		t.Fatal("checkpoint budget exceeded")
	}
	ledger := next[1]
	text := JoinMessageText(ledger)
	if ledger.TrustLevel != api.UntrustedExternal || ledger.UntrustedSource != "web,email" || !ledger.ContinuesTurn ||
		strings.Count(text, ifc.Snapshot(ctx).BoundaryNonce) != 2 || strings.Count(text, current) != 1 || strings.Contains(text, earlier) {
		t.Fatal("latest evidence missing, stale or promoted past its source boundary", text)
	}
	turn[len(turn)-1].Parts[0].Text = earlier
	next, ok = CompactActiveTurnWithReferences(ctx, turn, 1800, nil, granted)
	if !ok || strings.Contains(JoinMessageText(next[1]), current) {
		t.Fatal("older receipt preferred over latest verbatim batch")
	}
}

func TestReferenceProjectionCapsAndOffload(t *testing.T) {
	const query = "R-1 R-2 R-3 R-4"
	turn := referencedTurn(query, `{"a":"R-1"}`, `{"a":"R-2"}`, `{"a":"R-3"}`, `{"a":"R-4"}`)
	granted := func(string) bool { return true }
	next, ok := CompactActiveTurnWithReferences(t.Context(), turn, 1800, nil, granted)
	if !ok {
		t.Fatal("projection failed")
	}
	text := JoinMessageText(next[1])
	if strings.Count(text, `{"a":`) != 3 || strings.Contains(text, "R-1") {
		t.Fatal("wrong cap or order")
	}
	large := `{"id":"R-2","uri":"artifact://untrusted","long":"` + strings.Repeat("z", 1000) + `"}`
	turn = referencedTurn(query, large)
	offload := func(_ context.Context, raw string) (string, error) {
		if raw != large {
			t.Error("expected only the full projected result")
		}
		return "artifact://verified", nil
	}
	next, ok = CompactActiveTurnWithReferences(t.Context(), turn, 1800, offload, granted)
	if !ok || !strings.Contains(JoinMessageText(next[1]), "artifact://verified") || strings.Contains(JoinMessageText(next[1]), "artifact://untrusted") {
		t.Fatal("invalid artifact reference")
	}
}

func TestReferenceMatchRequiresValue(t *testing.T) {
	for _, raw := range []string{`{"R-1":"value"}`, `{"ref":"R-10"}`, `{"ref":"prefix-R-1"}`, `<source="R-1">`, `{"ref":"say \"R-1\""}`} {
		if containsIdentifier(raw, `"R-1"`) {
			t.Fatalf("matched %s", raw)
		}
	}
	for _, raw := range []string{`{"x":"R-1","y":true}`, `["R-1"]`, `{"x" : "R-1" }`} {
		if !containsIdentifier(raw, `"R-1"`) {
			t.Fatalf("missed %s", raw)
		}
	}
}
