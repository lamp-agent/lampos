package providers

import (
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestSmartRouterClassifiesWithoutChangingPrompt(t *testing.T) {
	route := NewRouter(RouterConfig{Enabled: true}, nil)
	for _, tt := range []struct {
		name, text string
		part       Part
		tools      int
		turns      int
		want       ModelTier
	}{
		{name: "short", text: "hello", turns: 1, want: TierEconomy},
		{name: "many offered tools alone", text: "hello", tools: 16, turns: 1, want: TierEconomy},
		{name: "ongoing", text: "continue", turns: 6, want: TierStandard},
		{name: "code", text: "Debug this ```go\npackage main\n```", turns: 1, want: TierFrontier},
		{name: "planning", text: "Design and implement a refactor", turns: 1, want: TierFrontier},
		{name: "multimodal with tools", text: "read this", part: Part{ImageURL: "https://example.com/image"}, tools: 12, turns: 1, want: TierFrontier},
		{name: "multimodal without tools", text: "read this", part: Part{ImageURL: "https://example.com/image"}, turns: 1, want: TierStandard},
		{name: "large prompt", text: strings.Repeat("x", 24000), turns: 1, want: TierFrontier},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := ChatRequest{Tools: make([]ToolDefinition, tt.tools)}
			for range tt.turns - 1 {
				req.Messages = append(req.Messages, Message{Role: api.User})
			}
			req.Messages = append(req.Messages, Message{Role: api.User, CacheBreakpoint: true, Parts: []Part{{Text: tt.text}, tt.part}})
			got, err := route.Select(req, RoutingInput{})
			if err != nil || got.Tier != tt.want || !got.Valid() {
				t.Fatalf("route = %#v, %v, want %s", got, err, tt.want)
			}
			if last := req.Messages[len(req.Messages)-1]; last.Parts[0].Text != tt.text || !last.CacheBreakpoint || len(req.Tools) != tt.tools {
				t.Fatal("router changed the ChatRequest")
			}
		})
	}
}

func TestSmartRouterPolicyOverridesAndPins(t *testing.T) {
	route := NewRouter(RouterConfig{}, nil)
	if route.Enabled("") || !route.Enabled(TierAuto) || !route.Enabled(TierStandard) {
		t.Fatal("router activation requires deployment or blueprint opt-in")
	}
	if !TierFrontier.Permits(TierStandard) || TierEconomy.Permits(TierFrontier) || TierStandard.Permits(TierAuto) {
		t.Fatal("blueprint cannot be widened by an override")
	}
	long := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: strings.Repeat("x", 24000)}}}}}
	pinned := RoutingDecision{TierEconomy, "simple"}
	for _, tt := range []struct {
		input RoutingInput
		want  RoutingDecision
	}{
		{RoutingInput{Override: TierStandard}, RoutingDecision{TierStandard, "override"}},
		{RoutingInput{Override: TierFrontier, BudgetPressure: true}, RoutingDecision{TierEconomy, "budget"}},
		{RoutingInput{Pinned: pinned}, pinned},
		{RoutingInput{Pinned: pinned, ToolFailures: 1}, pinned},
		{RoutingInput{Pinned: pinned, ToolFailures: 2, BudgetPressure: true}, pinned},
		{RoutingInput{Pinned: pinned, ToolFailures: 2}, RoutingDecision{TierStandard, "tool_failures"}},
		{RoutingInput{Pinned: RoutingDecision{TierStandard, "default"}, ToolFailures: 2}, RoutingDecision{TierFrontier, "tool_failures"}},
		{RoutingInput{Pinned: pinned, Override: TierEconomy, ToolFailures: 2}, pinned},
		{RoutingInput{Pinned: RoutingDecision{TierFrontier, "override"}, Override: TierFrontier, Defcon: 2}, RoutingDecision{TierEconomy, "defcon"}},
		{RoutingInput{Pinned: RoutingDecision{TierEconomy, "defcon"}, Override: TierFrontier}, RoutingDecision{TierEconomy, "defcon"}},
		{RoutingInput{Pinned: RoutingDecision{TierEconomy, "defcon"}, ToolFailures: 2}, RoutingDecision{TierEconomy, "defcon"}},
		{RoutingInput{Pinned: RoutingDecision{TierFrontier, "override"}, Override: TierStandard}, RoutingDecision{TierStandard, "override"}},
	} {
		if got, err := route.Select(long, tt.input); err != nil || got != tt.want {
			t.Fatalf("input = %#v, route = %#v, %v, want %#v", tt.input, got, err, tt.want)
		}
	}
	standardOnly := NewRouter(RouterConfig{}, func(role Role) bool { return role == DotChat })
	if got, err := standardOnly.Select(long, RoutingInput{}); err != nil || got != (RoutingDecision{TierStandard, "tier_unconfigured"}) {
		t.Fatalf("optional route fallback = %#v, %v", got, err)
	}
	for _, q := range []RoutingInput{{Override: TierFrontier}, {Defcon: 2}} {
		if _, err := standardOnly.Select(long, q); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("routing requirement %#v fell through: %v", q, err)
		}
	}
}
