package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/providers"
)

type packageModel struct {
	plugin.Base
	*extensionAssistant
}

// Start all three HTTP servers before publication. This test deliberately
// shares neither the plugin registry nor the extension store with the BFF.
func TestPluginSplitRuntimeInstallHydratesNextTurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const agent = "parcel-helper"
	owner := api.Scope{TenantID: "test-shop", UserID: "owner"}
	var tools, cards atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("client credentials forwarded")
		}
		switch r.URL.Path {
		case "/tool":
			if r.Header.Get("X-Lamp-Agent-Passport") == "" || r.Header.Get("X-Lamp-Signature-256") == "" {
				t.Error("missing tool authority")
			}
			tools.Add(1)
			io.WriteString(w, `{"status":"shipped","hidden":"omitted-field"}`)
		case "/card":
			var q enrichers.BusinessQuery
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.TenantID != owner.TenantID || q.UserID != owner.UserID || q.AgentID != agent || q.Ref != "42" || q.SessionID == "" || q.RunID == "" {
				t.Error("wrong card authority")
			}
			cards.Add(1)
			io.WriteString(w, `{"shipment":"Parcel 42 shipped","other":"private-note"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	file, err := os.Open("../deploy/configs/lamp.loopback.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cfg, err := Load(file, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	cfg.authorities = keys
	cfg.Edge.Enabled = false
	cfg.MediaDir = t.TempDir()
	cfg.internalOnly = true
	cfg.DevHands = false
	// Installation cannot widen an explicit operator tool ceiling.
	cfg.Profiles.Worker.Tools = append(cfg.Profiles.Worker.Tools, orderTool)
	cfg.Providers.Endpoints["shop"] = providers.Endpoint{Protocol: "plugin-chat", PluginID: "example.parcel", Model: "example", MaxConcurrency: 2, Timeout: 10 * time.Second}
	cfg.Providers.Routes[providers.Worker] = []string{"shop"}
	assistant := &extensionAssistant{}
	assistant.expected.Store(true)
	cfg.RegisterPlugins = func(r *plugin.Registry) error {
		return r.Register(&packageModel{plugin.Base{Name: "example.parcel", Slot: plugin.SlotProvider}, assistant}, nil)
	}
	t.Setenv("TEST_ORDER_SECRET", strings.Repeat("x", 40))
	cfg.RemoteTooling.Endpoints = []BusinessEndpoint{{URL: backend.URL + "/tool", AllowedAgents: []string{agent}, MinimumEffect: api.ReadOnly, UntrustedOutput: true, Secrets: map[string]string{"ORDERS": "TEST_ORDER_SECRET"}}}
	rt, err := newService(ctx, cfg, Roles{Harness: true}, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.close()
	ready := func() bool { return true }
	internal := httptest.NewServer(rt.handler(ready))
	defer internal.Close()
	brain, err := newBrainClient(internal.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	token, foreign := newUUID(), newUUID()
	gw := &service{brain: brain, roles: Roles{Gateway: true}, access: &access{userAuthority: keys[identity.Gateway], keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte(token))}, {owner: api.Scope{TenantID: "elsewhere", UserID: owner.UserID}, digest: sha256.Sum256([]byte(foreign))}}}}
	gw.config.RuntimeURL = internal.URL
	gw.config.Storage.Driver = "memory"
	front := httptest.NewServer(gw.handler(ready))
	defer front.Close()
	bff, err := app.Open(ctx, app.Config{GatewayURL: front.URL, ViewDir: t.TempDir(), CardDestinations: []enrichers.Destination{{ID: "parcels", URL: backend.URL + "/card", TenantID: owner.TenantID, AgentID: agent, Type: api.RemoteHTTP}}})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	server := httptest.NewServer(bff)
	defer server.Close()
	c := splitAgentClient{t, server.URL + "/bff/v1", token}
	c.request("POST", "/agents", "", createAgent{ID: agent, Archetype: registry.TaskSpecialist, Visibility: registry.Private, Version: registry.Version{SystemPrompt: "Check parcel status.", ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker}}}, nil, 201)
	const scope = "?agent_id=" + agent
	const install = "/plugins/install" + scope
	manifest := extension.Manifest{ID: "parcels", Version: "1.0.0", Tools: []extension.Tool{{RemoteToolSpec: api.RemoteToolSpec{
		Name: orderTool, Type: api.RemoteHTTP, SigningSecret: "ORDERS", Description: "Check parcel", EndpointURL: backend.URL + "/tool", ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`), SideEffectClass: api.ReadOnly}, Transform: "({order_label: input.status})"}},
		Enrichers: []extension.Enricher{{Tag: "lamp-card", Type: api.RemoteHTTP, Destination: "parcels", CardType: "order", Transform: "({title: input.shipment})"}}}
	other := splitAgentClient{t, c.base, foreign}
	other.request("POST", install, "", manifest, nil, 403, 404)
	c.request("POST", "/plugins/install?agent_id=dot-default", "", manifest, nil, 403)
	c.request("POST", install, "", manifest, nil, 200)
	bad := manifest
	bad.Triggers = []extension.Trigger{{Source: "bad", Transform: "while(true){}"}}
	c.request("POST", install, "", bad, nil, 400)
	var inventory pluginReply
	c.request("GET", "/plugins"+scope, "", nil, &inventory, 200)
	if len(inventory.Extensions) != 1 || !slices.ContainsFunc(inventory.Plugins, func(d plugin.Descriptor) bool { return d.ID == "example.parcel" && d.Health == "healthy" }) || !slices.ContainsFunc(inventory.Plugins, func(d plugin.Descriptor) bool { return d.ID == "bff.runtime" }) {
		t.Fatal("incomplete plugin list")
	}
	var receipt agentRunReceipt
	c.request("POST", "/agents/"+agent+"/messages", "order-42", map[string]string{"text": "Order 42"}, &receipt, 202)
	for {
		var run store.Run
		c.request("GET", "/runs/"+receipt.Run, "", nil, &run, 200)
		if run.Status == store.RunCompleted {
			break
		}
		if run.Status != store.RunRunning && run.Status != store.RunQueued {
			t.Fatalf("run failed %s (%s)", run.Status, run.LastError)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	req, err := http.NewRequestWithContext(ctx, "GET", c.base+"/sessions/"+receipt.Session+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	scan := bufio.NewScanner(resp.Body)
	for scan.Scan() {
		line := scan.Text()
		if !strings.HasPrefix(line, "data: ") || !strings.Contains(line, "ui.slot.ready") {
			continue
		}
		if !strings.Contains(line, "Parcel 42 shipped") || strings.Contains(line, "private-note") || assistant.projected.Load() != 1 || cards.Load() != 1 || tools.Load() != 1 {
			t.Fatalf("wrong hydration %s, tool=%d card=%d", line, tools.Load(), cards.Load())
		}
		resp.Body.Close()
		c.request("DELETE", "/plugins/parcels"+scope, "", nil, nil, 200)
		c.request("GET", "/plugins"+scope, "", nil, &inventory, 200)
		if len(inventory.Extensions) != 0 {
			t.Fatal("removed extension still visible")
		}
		return
	}
	t.Fatalf("no hydrated card: HTTP %d err=%v", resp.StatusCode, scan.Err())
}
