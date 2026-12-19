package engine

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/compaction"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestProjectionRetainsOpeningInCommitOrderWithinBudget(t *testing.T) {
	msg := func(role api.Role, text string) providers.Message {
		return providers.Message{Role: role, Parts: []providers.Part{{Text: text}}}
	}
	p := DefaultPrimaryProfile()
	p.MaxRecentTurns = 1
	summary := msg(api.System, "summary")
	greeting := msg(api.Assistant, "hello")
	marker := msg(api.System, "call started")
	earlyFinal := msg(api.Assistant, "I heard you")
	old := msg(api.User, "old turn")
	current := msg(api.User, "late user transcript")
	history := []providers.Message{summary, greeting, marker, earlyFinal, old, current}
	for _, tc := range []struct {
		name        string
		input, want []providers.Message
		budget      int
	}{
		{"before any user", history[:4], history[:4], 8000},
		{"one user turn and opening", history, []providers.Message{summary, greeting, marker, earlyFinal, current}, 8000},
		{"recent turn and summary take priority", history, []providers.Message{summary, current}, 2 + compaction.EstimateMessages([]providers.Message{summary, current})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p.MaxContextTokens = tc.budget
			got, err := project(tc.input, p, nil)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("projected %v, want %v, error %v", got, tc.want, err)
			}
		})
	}
}

func TestProjectionKeepsSummaryAndGroupsToolResults(t *testing.T) {
	msg := func(role api.Role, text string) providers.Message {
		return providers.Message{Role: role, Parts: []providers.Part{{Text: text}}}
	}
	p := DefaultPrimaryProfile()
	p.MaxRecentTurns = 1
	summary := msg(api.System, "known context")
	old := msg(api.User, "old")
	last := msg(api.User, "inspect this")
	last.Parts = append(last.Parts, providers.Part{ImageURL: "data:image/png;base64," + strings.Repeat("a", 16000)})
	assistant := providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "c", Name: "inspect", Arguments: "{}"}}}
	result := msg(api.Tool, "complete")
	result.ToolCallID = "c"
	out, err := project([]providers.Message{summary, old, last, assistant, result}, p, nil)
	if err != nil || len(out) != 4 || out[0].Role != api.System || len(out[1].Parts) != 2 || out[3].ToolCallID != "c" {
		t.Fatalf("incorrect projected history (length %d): %v", len(out), err)
	}
}

func TestTemporaryProjectionAndDurableCompactionUseDifferentPolicies(t *testing.T) {
	var repo store.Repository
	var lastInput []providers.Message
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, e func(providers.ChatDelta) error) error {
		lastInput = r.Messages
		return finish(e)
	}}
	h, s := setup(t, Config{
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return model, nil
		},
		Compact: func(ctx context.Context, s harness.Session, p HarnessProfile) error {
			if p.MaxRecentTurns != 10 {
				t.Fatalf("request changed durable policy: %d", p.MaxRecentTurns)
			}
			return store.Compact(ctx, repo, s, store.DefaultPolicy(), providers.Loopback{})
		},
	})
	repo = h.cfg.Store.(store.Repository)
	ctx := context.Background()
	one := 1
	for i := 0; i < 11; i++ {
		if err := h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "hello", Overrides: RunOverrides{MaxRecentTurns: &one}}, nil); err != nil {
			t.Fatal(err)
		}
		var users int
		for _, m := range lastInput {
			if m.Role == api.User {
				users++
			}
		}
		if users != one {
			t.Fatalf("expected just the latest turn; got %d", users)
		}
		w, err := repo.Recall(ctx, s.Owner, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		if i < 10 && w.Summary != nil {
			t.Fatal("temporary override compacted shared history")
		}
		if i == 10 && (w.Summary == nil || w.Summary.CoveredThrough != 2) {
			t.Fatal("11th completed turn did not summarize the oldest pair")
		}
	}
}

func TestInterruptedToolBatchIsNotReplayed(t *testing.T) {
	msg := func(role api.Role, text string) providers.Message {
		return providers.Message{Role: role, Parts: []providers.Part{{Text: text}}}
	}
	batch := providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "a"}, {ID: "b"}}}
	missing := []providers.Message{msg(api.User, "first"), batch, {Role: api.Tool, ToolCallID: "a"}, msg(api.User, "again")}
	out := completeHistory(missing)
	if len(out) != 2 || out[1].Parts[0].Text != "again" {
		t.Fatal(out)
	}
}
