package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestTraceTreeRequiresOriginalBusinessRoomGrants(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "app.chat", UserID: "shared"}
	msg := store.ExternalMessage{
		Owner: owner, AppID: "chat", AgentID: api.DefaultAgentID, Topology: "GROUP",
		ExternalSessionKey: "team", ExternalMessageID: "human-turn", UpsertSession: true,
		Participant: api.Participant{ActorID: "sam", ActorType: "HUMAN", DisplayName: "Sam"},
		Text:        "delegate this task", DeliveryMode: store.TriggerRun,
	}
	receipt, err := db.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	// Both actors have valid room membership and the same ID. Only the HUMAN
	// initiated this specific run, so checking room membership alone is unsafe.
	msg.ExternalMessageID, msg.Participant.ActorType, msg.DeliveryMode = "bot-turn", "AGENT", store.IngestOnly
	if _, err = db.Ingress(ctx, msg); err != nil {
		t.Fatal(err)
	}
	const specialist = "computer-operator"
	if _, err = db.AgentRegistry().Install(ctx, owner, specialist, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	target, err := db.AgentRegistry().Resolve(ctx, owner, specialist, 0)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(id string) store.Run {
		t.Helper()
		r, err := db.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || r == nil || r.ID != id {
			t.Fatalf("missing run claim %s: %v", id, err)
		}
		return *r
	}
	delegate := func(parent store.Run) store.Run {
		t.Helper()
		s, err := db.Get(ctx, owner, parent.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		e, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: api.Assistant, Modality: api.Text, Text: "child task"}, s.LastSeq)
		if err != nil {
			t.Fatal(err)
		}
		s.LastSeq = e.Seq
		child, err := harness.Spawn(s, e, newUUID())
		if err != nil {
			t.Fatal(err)
		}
		child.AgentID, child.AgentVersion = specialist, target.Version.Version
		run, err := db.CreateChildRun(store.WithRunFence(ctx, parent), child, store.Run{
			ID: newUUID(), SessionID: child.ID, Owner: owner,
			Input: json.RawMessage(`{"text":"private instruction","participant":{"actor_id":"sam","actor_type":"HUMAN","display_name":"Sam"}}`),
		})
		if err != nil || run.ParentRunID != parent.ID {
			t.Fatalf("delegation failed: %v", err)
		}
		return run
	}
	root := claim(receipt.RunID)
	child := claim(delegate(root).ID)
	leaf := delegate(child)
	key := strings.Repeat("k", 32)
	apps := &tenantAppRegistry{apps: map[string]tenantApp{}}
	grant := func(ids ...string) {
		apps.apps["chat"] = tenantApp{appPolicy: appPolicy{ID: "chat", Allowed: ids}, settings: TenantAppConfig{Status: "ACTIVE"}, key: sha256.Sum256([]byte(key))}
	}
	svc := &service{roles: Roles{Gateway: true, Harness: true}, access: &access{}, repo: db, runs: db, agents: db.AgentRegistry(), tenantApps: apps}
	router := svc.handler(func() bool { return true })
	get := func(id, actorType string, wantNodes int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, agentAPIPrefix+"/runs/"+id+"/trace-tree", nil)
		req.Header.Set("X-Lamp-App-Key", key)
		req.Header.Set("X-Lamp-User-ID", owner.UserID)
		req.Header.Set("X-Lamp-Actor-ID", "sam")
		req.Header.Set("X-Lamp-Actor-Type", actorType)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if wantNodes == 0 {
			if w.Code != http.StatusForbidden && w.Code != http.StatusNotFound || strings.Contains(w.Body.String(), "subtree_usage") || strings.Contains(w.Body.String(), leaf.ID) {
				t.Fatalf("unauthorized tree response, got HTTP %d", w.Code)
			}
			return
		}
		var tree api.TraceTree
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &tree) != nil || tree.RootRunID != id || len(tree.Nodes) != wantNodes ||
			tree.Nodes[0].ParentRunID != "" || tree.Nodes[wantNodes-1].RunID != leaf.ID || strings.Contains(w.Body.String(), "private instruction") {
			t.Fatalf("unexpected %s subtree: HTTP %d (%s)", id, w.Code, w.Body.String())
		}
	}
	grant(api.DefaultAgentID, specialist)
	get(root.ID, "HUMAN", 3)
	get(child.ID, "HUMAN", 2)
	get(leaf.ID, "HUMAN", 1)
	get(root.ID, "AGENT", 0)
	get(child.ID, "AGENT", 0)
	// An exchanged token may expire between successful room authorization
	// and the RPC. Reuse the verified principal, with no timing-dependent sleep.
	actor := appPrincipal{Owner: owner, Policy: apps.apps["chat"].appPolicy, Actor: "sam", ActorType: "HUMAN", AgentID: specialist, Deadline: time.Now().Add(-time.Second)}
	expired := httptest.NewRequestWithContext(context.WithValue(ctx, appContextKey{}, actor), http.MethodGet, agentAPIPrefix+"/runs/"+leaf.ID+"/trace-tree", nil)
	expired.SetPathValue("run_id", leaf.ID)
	w := httptest.NewRecorder()
	svc.traceTree(w, expired, owner)
	if w.Code != http.StatusForbidden && w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), leaf.ID) {
		t.Fatalf("expired principal received subtree, HTTP %d", w.Code)
	}
	// A revoked descendant must block totals on a still-authorized root.
	grant(api.DefaultAgentID)
	get(root.ID, "HUMAN", 0)
	// The specialist still has a grant on both task sessions. Direct access
	// must also follow the chain back to the original external room.
	grant(specialist)
	get(child.ID, "HUMAN", 0)
	get(leaf.ID, "HUMAN", 0)
	grant(api.DefaultAgentID, specialist)
	get(leaf.ID, "HUMAN", 1)
	if _, err = db.CommitRunStep(ctx, root, store.RunStep{Status: store.RunCompleted}); err != nil {
		t.Fatal(err)
	}
	if err = db.ArchiveTask(ctx, owner, root.SessionID); err != nil {
		t.Fatal(err)
	}
	get(leaf.ID, "HUMAN", 0)
}
