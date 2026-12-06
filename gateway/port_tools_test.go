package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func TestExposePortFencedProbeAndPublicReceipt(t *testing.T) {
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	session := harness.Session{ID: "session", Owner: owner, DotID: "dot", AgentID: "computer-operator", AgentVersion: 2}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scopes, err := keys[identity.Computerd].VerifyPassport(r.Header.Get(identity.PassportHeader), owner, session.ID, hands.PreviewScope)
		if err != nil || !scopes.Allows("tool:expose_port") || scopes.Act.LeaseEpoch != 1 {
			t.Error("missing fenced tool passport", err)
			w.WriteHeader(403)
			return
		}
		if r.URL.Path != "/v1/hands/preview/ports" {
			t.Error("unexpected path", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(hands.PreviewPortsResult{SandboxID: hands.OwnerKey(owner), Ports: []int{5173}})
	}))
	defer host.Close()
	h, err := newHands(HandsConfig{URL: host.URL}, func(string) string { return "" }, host.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	h.enableIdentity(nil, keys[identity.Runtime])
	scopes := []string{hands.PreviewScope, "tool:expose_port", "tool:list_ports"}
	parent, err := identity.AgentRootGrant(owner, "dot", session.ID, session.AgentID, session.AgentVersion, scopes, 1)
	if err != nil {
		t.Fatal(err)
	}
	var revoked atomic.Bool
	ctx, stop, err := keys[identity.Runtime].BindAgentPassport(t.Context(), parent, identity.DelegationSpec{AgentID: session.AgentID, AgentVersion: session.AgentVersion, DotID: "dot", SessionID: session.ID, RunID: "run", LeaseEpoch: 1, Scopes: scopes}, func(context.Context, api.Scope, identity.Actor) error {
		if revoked.Load() {
			return api.ErrForbidden
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	ctx = harness.WithToolSession(ctx, session)
	tool := operationalTools{hands: h}
	in := providers.ToolCall{ID: "preview", Name: "expose_port", Arguments: `{"port":5173,"label":"Dashboard","visibility":"private"}`}
	if _, err = tool.Invoke(ctx, owner, in); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing operation key", err)
	}
	ctx = api.WithToolIdempotencyKey(ctx, api.ToolIdempotencyKey("run", 1, in.ID))
	raw, err := tool.Invoke(ctx, owner, in)
	if err != nil {
		t.Fatal(err)
	}
	var receipt hands.PreviewReceipt
	if json.Unmarshal(raw, &receipt) != nil || receipt.SandboxID != hands.OwnerKey(owner) || receipt.Port != 5173 || receipt.Visibility != "private" {
		t.Fatal(string(raw))
	}
	kind, public := neutralEvent(store.RunEvent{Seq: 41, Type: "agent.preview.ready", Data: raw})
	var data map[string]any
	if json.Unmarshal(public, &data) != nil || kind != "agent.preview.ready" || data["preview_id"] != "41" || len(data) != 4 || strings.Contains(string(public), receipt.SandboxID) {
		t.Fatal(string(public))
	}
	for _, args := range []string{`{"port":80,"label":"Local"}`, `{"port":5173,"label":"Local","visibility":"public"}`, `{"port":5173,"label":"Local","host":"other"}`} {
		bad := in
		bad.Arguments = args
		if _, err := tool.Invoke(ctx, owner, bad); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(args, err)
		}
	}
	list, err := tool.Invoke(ctx, owner, providers.ToolCall{Name: "list_ports", Arguments: "{}"})
	if err != nil || string(list) != `{"ports":[5173]}` {
		t.Fatal(string(list), err)
	}
	revoked.Store(true)
	if _, err = tool.Invoke(ctx, owner, in); !errors.Is(err, api.ErrForbidden) || calls.Load() != 2 {
		t.Fatal("revoked lease reached sandbox", calls.Load(), err)
	}
}
