package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestRealtimeCompanionHandoffUsesCurrentBlueprints(t *testing.T) {
	ctx := t.Context()
	repo := store.NewMemory()
	catalog := repo.AgentRegistry()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	for _, a := range []struct {
		id, archetype string
		version       registry.Version
	}{
		{"voice-researcher", registry.TaskSpecialist, registry.Version{SystemPrompt: "research version one", ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker}, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"inspect"}}}},
		{"voice-companion", registry.Companion, registry.Version{SystemPrompt: "voice version one", HandoffAgentIDs: []string{"voice-researcher"}, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"spawn_subagent"}}}},
	} {
		if _, err := catalog.Create(ctx, owner, registry.Definition{ID: a.id, Archetype: a.archetype}, a.version); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, a.id, registry.InstallOptions{CustomPersonaOverride: "concise"}); err != nil {
			t.Fatal(err)
		}
	}
	parent, err := repo.OpenAgentSession(ctx, owner, "voice-companion", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = catalog.Publish(ctx, owner, parent.AgentID, registry.Version{SystemPrompt: "voice version two", HandoffAgentIDs: []string{"voice-researcher"}, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"spawn_subagent"}}}); err != nil {
		t.Fatal(err)
	}
	type observation struct {
		role providers.Role
		req  providers.ChatRequest
	}
	childTurns := make(chan observation, 1)
	up := &testStream{events: make(chan providers.RealtimeEvent, 4)}
	rp := &realtimeFixture{stream: up}
	h, err := New(Config{Store: repo, Agents: catalog, Tools: &fixtures{},
		Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			return scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				childTurns <- observation{role, r}
				return finish(emit)
			}}, nil
		},
		Realtime: func(_ context.Context, role providers.Role) (providers.RealtimeProvider, error) {
			if role != providers.DotRealtime {
				t.Fatalf("unexpected realtime role %q", role)
			}
			return rp, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if _, err = h.append(ctx, &parent, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "prior history"}); err != nil {
		t.Fatal(err)
	}
	up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "question", Text: "private transcript"}
	denied := call("denied", "spawn_subagent", `{"task":"review","target_agent_id":"computer-operator"}`)
	allowed := call("allowed", "spawn_subagent", `{"task":"review","target_agent_id":"voice-researcher"}`)
	up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &denied}
	up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &allowed}
	close(up.events)
	if err = (StreamDriver{h}).Run(ctx, CallRequest{Owner: owner, SessionID: parent.ID, CallID: uuid(), Mode: providers.Video, SyncCallContext: true}, &testStream{}); err != nil {
		t.Fatal(err)
	}
	if len(rp.options.Context) != 0 || !strings.HasPrefix(rp.options.Instructions, "voice version two") || !strings.Contains(rp.options.Instructions, "concise") || len(rp.options.Tools) != 1 || rp.options.Tools[0].Name != "spawn_subagent" {
		t.Fatal(rp.options)
	}
	var accepted struct {
		SessionID string `json:"session_id"`
		AgentID   string `json:"agent_id"`
		Version   int    `json:"agent_version"`
	}
	var rejected bool
	for _, e := range up.sent {
		if r := e.ToolResult; r != nil {
			switch r.CallID {
			case denied.ID:
				rejected = r.IsError && strings.Contains(string(r.Output), api.ErrUnauthorizedForAgent.Error())
			case allowed.ID:
				if r.IsError || json.Unmarshal(r.Output, &accepted) != nil {
					t.Fatal(r)
				}
			}
		}
	}
	if !rejected || accepted.AgentID != "voice-researcher" || accepted.Version != 1 {
		t.Fatal(up.sent)
	}
	child, err := repo.Get(ctx, owner, accepted.SessionID)
	if err != nil || child.AgentID != accepted.AgentID || child.ParentSessionID != parent.ID || child.SpawnedFromEventID == "" {
		t.Fatal(child, err)
	}
	window, err := repo.Recall(ctx, owner, parent.ID)
	if err != nil || slices.ContainsFunc(window.Events, func(e harness.SessionEvent) bool { return e.Text == "private transcript" }) {
		t.Fatal(window, err)
	}
	select {
	case turn := <-childTurns:
		if turn.role != providers.Worker || turn.req.Messages[0].Parts[0].Text != "research version one" || len(turn.req.Tools) != 1 || turn.req.Tools[0].Name != "inspect" {
			t.Fatal(turn)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("specialist did not run")
	}
}
