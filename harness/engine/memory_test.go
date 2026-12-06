package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

type memoryFixture struct {
	owner api.Scope
	dot   string
	reads int
}

func (*memoryFixture) Put(context.Context, harness.Memory) error {
	return nil
}

func (m *memoryFixture) Search(_ context.Context, owner api.Scope, dot, query string) ([]harness.Memory, error) {
	if owner != m.owner || dot != m.dot || query != "food" {
		return nil, api.ErrForbidden
	}
	m.reads++
	return []harness.Memory{{ID: "1", DotID: dot, Owner: owner, Fact: "likes pears"}}, nil
}

func (m *memoryFixture) SearchAgent(ctx context.Context, owner api.Scope, dot, agent string, global bool, query string) ([]harness.Memory, error) {
	if agent != api.DefaultAgentID || !global {
		return nil, api.ErrForbidden
	}
	rows, err := m.Search(ctx, owner, dot, query)
	for i := range rows {
		rows[i].Scope = harness.UserGlobal
	}
	return rows, err
}
func TestCallAndTurnSearchSameOwnerScopedMemory(t *testing.T) {
	ctx := context.Background()
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"search_memory"}
	m := &memoryFixture{}
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := req.Messages[len(req.Messages)-1]
		if last.Role == api.Tool {
			if !strings.Contains(last.Parts[0].Text, "likes pears") {
				t.Fatal(last)
			}
			return finish(emit)
		}
		return batch(emit, call("text", "search_memory", `{"query":"food"}`))
	}}
	up := &testStream{events: make(chan providers.RealtimeEvent, 1)}
	h, s := setup(t, Config{Primary: p, Memory: m, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
		return &realtimeFixture{stream: up}, nil
	}})
	m.dot, m.owner = s.DotID, s.Owner
	if err := h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "?"}, nil); err != nil {
		t.Fatal(err)
	}
	c := call("voice", "search_memory", `{"query":"food"}`)
	up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
	close(up.events)
	err := (StreamDriver{h}).Run(ctx, CallRequest{CallID: uuid(), SessionID: s.ID, Owner: s.Owner, Mode: providers.Voice}, &testStream{})
	if err != nil || m.reads != 2 || len(up.sent) != 1 || !strings.Contains(string(up.sent[0].ToolResult.Output), "likes pears") {
		t.Fatal(err, m.reads, up.sent)
	}
}
