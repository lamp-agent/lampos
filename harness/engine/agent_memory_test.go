package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestAgentMemoryPolicyAcrossToolsAndPrompt(t *testing.T) {
	h, a := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return nil, nil }})
	db := h.cfg.Store.(*store.Memory)
	h.cfg.Memory = db
	catalog := db.AgentRegistry()
	if _, err := catalog.Create(t.Context(), a.Owner, registry.Definition{ID: "agent-b", Visibility: registry.Private, Archetype: registry.Companion}, registry.Version{SystemPrompt: "Second agent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Install(t.Context(), a.Owner, "agent-b", registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	b, err := db.OpenAgentSession(t.Context(), a.Owner, "agent-b", "memory test")
	if err != nil {
		t.Fatal(err)
	}
	profile := DefaultPrimaryProfile()
	profile.ToolNames = []string{"search_memory", "save_memory"}
	profile.MemoryPolicy = registry.GlobalAndAgent
	origin := harness.SessionEvent{ID: uuid()}
	invoke := func(s harness.Session, p HarnessProfile, id, name, args string) (string, error) {
		defs, err := h.available(t.Context(), s, p)
		if err != nil {
			return "", err
		}
		out, err := h.invoke(t.Context(), s, origin, p, defs, providers.ToolCall{ID: id, Name: name, Arguments: args})
		return string(out), err
	}
	for i := 0; i < 2; i++ {
		if _, err := invoke(a, profile, "local", "save_memory", `{"fact":"notebook private entry"}`); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := invoke(a, profile, "shared", "save_memory", `{"scope":"USER_GLOBAL","fact":"notebook global entry"}`); err != nil {
		t.Fatal(err)
	}
	external := harness.WithUntrustedInterop(t.Context())
	if rows, err := h.searchMemories(external, a, profile, "notebook"); err != nil || len(rows) != 0 {
		t.Fatalf("external memory access: %d rows, %v", len(rows), err)
	}
	if _, err := h.saveMemory(external, a, origin, profile, call("external", "save_memory", `{"fact":"third-party text"}`)); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("external statements became personal facts: %v", err)
	}
	for _, tc := range []struct {
		session       harness.Session
		policy        string
		global, local bool
	}{
		{a, registry.GlobalAndAgent, true, true}, {b, registry.GlobalAndAgent, true, false}, {a, registry.AgentOnly, false, true}, {b, registry.AgentOnly, false, false},
	} {
		p := profile
		p.MemoryPolicy = tc.policy
		text, err := invoke(tc.session, p, "lookup", "search_memory", `{"query":"notebook"}`)
		if err != nil || strings.Contains(text, "global entry") != tc.global || strings.Contains(text, "private entry") != tc.local || strings.Count(text, "private entry") > 1 {
			t.Fatal(tc, text, err)
		}
		msgs, err := h.modelInput(t.Context(), tc.session, []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "notebook"}}}}, &viewState{}, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		var prefix string
		for _, msg := range msgs {
			if msg.Role == api.System {
				for _, part := range msg.Parts {
					prefix += part.Text
				}
			}
		}
		if strings.Contains(prefix, "global entry") != tc.global || strings.Contains(prefix, "private entry") != tc.local {
			t.Fatal(tc, prefix)
		}
	}
	narrow := profile
	narrow.MemoryPolicy = registry.AgentOnly
	if _, err := invoke(b, narrow, "blocked", "save_memory", `{"scope":"USER_GLOBAL","fact":"no"}`); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	disabled := profile
	disabled.MemoryPolicy = registry.NoMemory
	defs, err := h.available(t.Context(), a, disabled)
	if err != nil || slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == "search_memory" || d.Name == "save_memory" }) {
		t.Fatal(defs, err)
	}
	if _, err = invoke(a, disabled, "blocked", "search_memory", `{"query":"notebook"}`); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	foreign := a
	foreign.Owner.TenantID = "other"
	if _, err = invoke(foreign, profile, "foreign", "search_memory", `{"query":"notebook"}`); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestDelegatedBusinessMemoryUsesOriginalRoomAndSpeaker(t *testing.T) {
	h, primary := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return nil, nil }})
	db := h.cfg.Store.(*store.Memory)
	h.cfg.Memory = db
	ctx := t.Context()
	p := DefaultPrimaryProfile()
	p.MemoryPolicy = registry.GlobalAndAgent
	p.ToolNames = []string{"search_memory", "save_memory"}
	origin := harness.SessionEvent{ID: uuid()}
	if _, err := h.saveMemory(ctx, primary, origin, p, call("seed", "save_memory", `{"fact":"confidential notebook"}`)); err != nil {
		t.Fatal(err)
	}
	speaker := api.Participant{ActorID: primary.Owner.UserID, DisplayName: "Owner", ActorType: "HUMAN"}
	for _, room := range []string{"DIRECT", "GROUP"} {
		receipt, err := db.Ingress(ctx, store.ExternalMessage{Owner: primary.Owner, AppID: "im", AgentID: primary.AgentID, ExternalSessionKey: room, ExternalMessageID: "origin", Topology: room, UpsertSession: true, Text: "notebook", Participant: speaker, DeliveryMode: store.IngestOnly})
		if err != nil {
			t.Fatal(err)
		}
		child := harness.Session{ID: uuid(), Owner: primary.Owner, DotID: primary.DotID, AgentID: primary.AgentID, AgentVersion: primary.AgentVersion, AppID: "im", Kind: harness.Task, ParentSessionID: receipt.SessionID, SpawnedFromEventID: receipt.EventID, Topology: "DIRECT"}
		if err := db.CreateTask(ctx, child); err != nil {
			t.Fatal(err)
		}
		for _, actor := range []string{speaker.ActorID, "guest"} {
			who := speaker
			who.ActorID = actor
			step := api.WithInitiatingParticipant(ctx, who)
			allowed := room == "DIRECT" && actor == speaker.ActorID
			facts, err := h.searchMemories(step, child, p, "notebook")
			if err != nil || (len(facts) != 0) != allowed {
				t.Fatalf("%s/%s search: %v %v", room, actor, facts, err)
			}
			msgs, err := h.appendRelevantMemory(step, child, p, nil, []string{"notebook"}, false)
			if err != nil || (len(msgs) != 0) != allowed {
				t.Fatalf("%s/%s projected memory: %v %v", room, actor, msgs, err)
			}
			_, err = h.saveMemory(step, child, origin, p, call("save", "save_memory", `{"fact":"new preference"}`))
			if allowed && err != nil || !allowed && !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("%s/%s write: %v", room, actor, err)
			}
		}
	}
}
