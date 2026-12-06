package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

func TestSteerKeepsItsTurnAndActiveToolGrants(t *testing.T) {
	h := &DynamicHarness{}
	input := harness.SessionEvent{Role: api.User, Modality: api.Text, Subtype: "STEER", Text: "use the second file"}
	state := newView()
	state.nextTurn()
	state.Mounted["inspect"] = true
	if err := h.replayEvent(&state, input); err != nil || state.Turn != 1 || !state.Mounted["inspect"] {
		t.Fatalf("replaying steer changed the active turn: %+v, %v", state, err)
	}
	m, err := h.content(t.Context(), api.Scope{}, input)
	if err != nil || m.Role != api.User {
		t.Fatalf("steer message: %+v, %v", m, err)
	}
	history := []providers.Message{
		{Role: api.User, Parts: []providers.Part{{Text: "previous turn"}}},
		{Role: api.User, Parts: []providers.Part{{Text: "inspect the two files"}}},
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "call", Name: "inspect", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "call", Parts: []providers.Part{{Text: "two files"}}}, m,
	}
	p := DefaultPrimaryProfile()
	p.MaxRecentTurns = 1
	view, err := project(history, p, nil)
	if err != nil || len(view) != 4 || view[0].Parts[0].Text != "inspect the two files" || view[3].Parts[0].Text != input.Text {
		t.Fatalf("compacted current turn: %+v, %v", view, err)
	}
}

func TestProjectionMarksStaticPromptAndCommittedSummaryForCaching(t *testing.T) {
	h, session := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	window := harness.Window{
		Summary: &harness.SessionEvent{Role: api.System, Modality: api.Summary, Text: "durable summary"},
		Events:  []harness.SessionEvent{{Role: api.User, Modality: api.Text, Text: "variable question"}},
	}
	history, err := h.history(t.Context(), session, window)
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.responseDirectives = "turn-specific preference"
	messages, err := h.modelInput(t.Context(), session, history, newView(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var marked []string
	for _, m := range messages {
		if m.CacheBreakpoint {
			marked = append(marked, m.Parts[0].Text)
		}
	}
	if len(marked) != 2 || marked[0] != systemInstructions || marked[1] != "durable summary" {
		t.Fatalf("cached sections: %q", marked)
	}
}

func TestResponseDirectivesAreTurnScopedAndPublicSummaryIsSeparate(t *testing.T) {
	const format = "Return shareable references in the answer."
	var inputs [][]providers.Message
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		inputs = append(inputs, req.Messages)
		return emit(providers.ChatDelta{PublicSummary: "Checking the references.", Text: "Here is the answer.", FinishReason: "stop"})
	}}
	h, session := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	var events []RuntimeEvent
	collect := func(e RuntimeEvent) error { events = append(events, e); return nil }
	for _, directives := range []string{format, ""} {
		err := h.RunTurn(t.Context(), session.Owner, session.ID, TurnInput{Text: "question", Overrides: RunOverrides{ResponseDirectives: directives}}, collect)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(inputs) != 2 || inputs[0][0].Parts[0].Text != inputs[1][0].Parts[0].Text {
		t.Fatal("the stable agent prefix changed")
	}
	for i, messages := range inputs {
		found := 0
		for _, m := range messages {
			for _, p := range m.Parts {
				if p.Text == format {
					if m.Role != api.User {
						t.Fatal("client text gained system authority")
					}
					found++
				}
				if strings.Contains(p.Text, "Checking the references.") {
					t.Fatal("a public summary was replayed as an answer")
				}
			}
		}
		if found != 1-i {
			t.Fatalf("request %d has %d format instructions", i, found)
		}
	}
	var summaries, answers int
	for _, event := range events {
		switch event.Type {
		case "assistant.thinking.delta":
			if event.Text != "Checking the references." {
				t.Fatal(event)
			}
			summaries++
		case "text.delta":
			if event.Text != "Here is the answer." {
				t.Fatal(event)
			}
			answers++
		}
	}
	if summaries != 2 || answers != 2 {
		t.Fatalf("summaries=%d answers=%d", summaries, answers)
	}
	for _, invalid := range []string{strings.Repeat("a", 8193), "invalid\x00text", string([]byte{0xff})} {
		if _, err := ResolveProfile(DefaultPrimaryProfile(), RunOverrides{ResponseDirectives: invalid}); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("invalid directive accepted: %v", err)
		}
	}
}
