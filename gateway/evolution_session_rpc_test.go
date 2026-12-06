package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestRealtimeSessionRegistryRPCChecksAssignmentAndScope(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	rt := &service{roles: Roles{Harness: true}, repo: db, runs: db, agents: db.AgentRegistry(), runtimeAuthority: keys[identity.Runtime]}
	mux := http.NewServeMux()
	rt.mountBrain(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client, err := newBrainClient(server.URL, "", keys[identity.Realtime])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.client.CloseIdleConnections)
	lookup := remoteAgentRegistry{brain: client}
	ctx := t.Context()
	owner := api.Scope{TenantID: "blue", UserID: "same-subject"}
	_, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := lookup.ResolveSession(ctx, owner, session.AgentID, session.ID, session.AgentVersion)
	if err != nil || snap.Version.Version != session.AgentVersion {
		t.Fatalf("expected assigned version: %+v %v", snap, err)
	}
	if _, err = lookup.ResolveSession(ctx, owner, session.AgentID, session.ID, session.AgentVersion+1); err == nil {
		t.Fatal("remote accepted an arbitrary revision")
	}
	if _, err = lookup.ResolveSession(ctx, api.Scope{TenantID: "red", UserID: owner.UserID}, session.AgentID, session.ID, 0); err == nil {
		t.Fatal("cross-tenant read of session assignment")
	}
	other := "different-agent"
	if _, err = db.AgentRegistry().Create(ctx, owner, registry.Definition{ID: other}, registry.Version{SystemPrompt: "other"}); err != nil {
		t.Fatal(err)
	}
	if _, err = lookup.ResolveSession(ctx, owner, other, session.ID, 0); err == nil {
		t.Fatal("remote accepted a different installed agent")
	}
	if selected, err := lookup.RouteNewSession(ctx, owner, other, "abc8d1f4-c411-4c3c-8d09-417563f1d574"); err != nil || selected.Version.Version != 1 {
		t.Fatalf("expected current behavior for an ordinary session: %+v %v", selected, err)
	}
}
