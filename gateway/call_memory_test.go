package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func TestSplitRealtimeMemoryUsesCurrentCanonicalSession(t *testing.T) {
	f := newIdentityFixture(t)
	ctx := t.Context()
	catalog := f.repo.AgentRegistry()
	agent := "local-notes"
	if _, err := catalog.Create(ctx, f.root.Owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, registry.Version{
		SystemPrompt: "Keep notes", MemoryPolicy: registry.AgentOnly, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"search_memory", "save_memory"}},
	}); err != nil {
		t.Fatal(err)
	}
	local, err := f.repo.OpenAgentSession(ctx, f.root.Owner, agent, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := engine.Config{Store: f.repo, Agents: catalog, Memory: f.repo, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}}
	f.service.kernel, err = engine.NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.service.kernel.Close()
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, "", f.keys[identity.Realtime])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	dotFact := harness.Memory{Owner: f.root.Owner, DotID: f.dot.ID, ID: newUUID(), Fact: "shared notebook", Scope: harness.UserGlobal}
	dotNotes := brain.callMemoryForSession(f.root)
	if err := dotNotes.Put(ctx, dotFact); err != nil {
		t.Fatal(err)
	}
	fact := harness.Memory{Owner: local.Owner, DotID: local.DotID, AgentID: agent, ID: newUUID(), Fact: "private notebook", Scope: harness.AgentScoped}
	notes := brain.callMemoryForSession(local)
	if err := notes.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	rows, err := notes.SearchAgent(ctx, local.Owner, local.DotID, agent, false, "notebook")
	if err != nil || len(rows) != 1 || rows[0] != fact {
		t.Fatalf("private session facts %+v: %v", rows, err)
	}
	if _, err = notes.SearchAgent(ctx, local.Owner, local.DotID, agent, true, "notebook"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("server accepted global read: %v", err)
	}
	if err = notes.Put(ctx, dotFact); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("server accepted global write: %v", err)
	}
	rows, err = dotNotes.SearchAgent(ctx, f.root.Owner, local.DotID, f.root.AgentID, true, "notebook")
	if err != nil || len(rows) != 1 || rows[0] != dotFact {
		t.Fatalf("global facts %+v: %v", rows, err)
	}
	window := &harness.MemoryRange{Axis: "recorded", From: time.Now().Add(-time.Hour), Until: time.Now().Add(time.Hour)}
	ranged := notes.(harness.TemporalAgentMemoryStore)
	if _, err := ranged.SearchAgentRange(ctx, local.Owner, local.DotID, agent, true, "notebook", true, window); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("time filter bypassed global read limit: %v", err)
	}
	rec, err := f.repo.PutFactStudio(ctx, harness.Memory{Owner: local.Owner, DotID: local.DotID, AgentID: agent, Scope: harness.AgentScoped, Fact: "recorded notebook"}, 4)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = ranged.SearchAgentRange(ctx, local.Owner, local.DotID, agent, false, "notebook", true, window)
	if err != nil || len(rows) != 1 || rows[0].ID != rec.ID {
		t.Fatalf("split ranged recall: %+v %v", rows, err)
	}
	if err := f.repo.DeleteFact(ctx, local.Owner, rec.ID); err != nil {
		t.Fatal(err)
	}
	rows, err = ranged.SearchAgentRange(ctx, local.Owner, local.DotID, agent, false, "notebook", true, window)
	if err != nil || len(rows) != 0 {
		t.Fatalf("forgotten split call evidence: %+v %v", rows, err)
	}

	// The running caller cannot use a grant after publication revokes memory.
	if _, err := catalog.Publish(ctx, f.root.Owner, agent, registry.Version{SystemPrompt: "New notes", MemoryPolicy: registry.NoMemory}); err != nil {
		t.Fatal(err)
	}
	if _, err = notes.SearchAgent(ctx, local.Owner, local.DotID, agent, false, "notebook"); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale memory revision: %v", err)
	}
	current, err := f.repo.Get(ctx, local.Owner, local.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = brain.callMemoryForSession(current).SearchAgent(ctx, current.Owner, current.DotID, agent, false, "notebook"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked memory read: %v", err)
	}
	forged := local
	forged.Owner.TenantID = "other-tenant"
	if _, err := brain.callMemoryForSession(forged).SearchAgent(ctx, forged.Owner, forged.DotID, agent, false, "notebook"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("foreign session: %v", err)
	}
	unauthorized, err := newBrainClient(server.URL, "", f.keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	defer unauthorized.client.CloseIdleConnections()
	if _, err := unauthorized.callMemoryForSession(local).SearchAgent(ctx, local.Owner, local.DotID, agent, false, "notebook"); err == nil {
		t.Fatal("computer workload accepted")
	}
}
