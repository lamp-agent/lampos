package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app/enrichers"
)

func TestPluginManagementAndLiveSlot(t *testing.T) {
	const manifest = "id: invoices\nversion: 1.0.0\nenrichers:\n  - tag: lamp-card\n    type: HTTP_WEBHOOK\n    card_type: bill\n    destination: bills\n"
	var installed atomic.Bool
	var lookups atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer owner" {
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/v1/agent-api/plugins":
			if r.Method != "GET" || r.URL.Query().Get("agent_id") != "billing" {
				t.Error("wrong inventory request")
			}
			fmt.Fprint(w, `{"plugins":[{"id":"core","kind":"provider","extra":1},{"id":"bff.tool","kind":"bff_enricher","health":"stale"},{"id":"bff.canvas","kind":"bff_enricher","version":"2.0.0"},{"id":"bff.canvas","kind":"provider","version":"1.0.0"},{"id":"bff.canvas","kind":"bff_enricher","version":"1.0.0","health":"unhealthy"}],"extensions":[{"id":"invoices"}]}`)
		case "/v1/agent-api/plugins/install":
			body, _ := io.ReadAll(r.Body)
			if string(body) != manifest || r.Header.Get("Content-Type") != "application/yaml" || r.Method != "POST" || r.URL.Query().Get("agent_id") != "billing" {
				t.Error("installation body or scope changed")
			}
			installed.Store(true)
			w.WriteHeader(201)
		case "/v1/agent-api/plugins/invoices":
			if r.Method != "DELETE" || r.URL.Query().Get("agent_id") != "billing" {
				t.Error("incorrect removal scope")
			}
			installed.Store(false)
			w.WriteHeader(204)
		case "/v1/agent-api/plugins/cards":
			if r.URL.Query().Get("session_id") != "s" {
				t.Error("wrong session")
			}
			if installed.Load() {
				fmt.Fprint(w, `{"enrichers":[{"tag":"lamp-card","type":"HTTP_WEBHOOK","card_type":"bill","destination":"bills"}]}`)
			} else {
				fmt.Fprint(w, `{"enrichers":[]}`)
			}
		case "/v1/agent-api/sessions/s":
			w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
			writeJSON(w, map[string]any{"id": "s", "agent_id": "billing", "viewer": api.SessionViewer{TenantID: "tenant", UserID: "user"}})
		case "/v1/agent-api/sessions/s/stream":
			w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
			w.Header().Set("Content-Type", "text/event-stream")
			data, _ := json.Marshal(map[string]any{"seq_no": 1, "type": "agent.message.delta", "session_id": "s", "run_id": "r", "data": map[string]string{"text": `<lamp-card type="bill" ref="a1" />`}})
			fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
		default:
			t.Errorf("unexpected gateway request %s", r.URL.Path)
		}
	}))
	defer gateway.Close()
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		var q enrichers.BusinessQuery
		if r.Header.Get("Authorization") != "" || json.NewDecoder(r.Body).Decode(&q) != nil || q.AgentID != "billing" || q.SessionID != "s" || q.Ref != "a1" || q.TenantID != "tenant" {
			t.Error("wrong remote authority")
		}
		writeJSON(w, enrichers.BusinessCard{Title: "Invoice ready"})
	}))
	defer business.Close()
	raw, _ := json.Marshal([]enrichers.Destination{{ID: "bills", Type: api.RemoteHTTP, TenantID: "tenant", AgentID: "billing", URL: business.URL}})
	t.Setenv("LAMP_APP_CARD_DESTINATIONS", string(raw))
	server, err := Open(t.Context(), Config{ViewDir: t.TempDir(), GatewayURL: gateway.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	call := func(method, path, body, auth string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, httpServer.URL+"/bff/v1"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/yaml")
		}
		response, err := httpServer.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		b, err := io.ReadAll(response.Body)
		if err != nil || response.StatusCode != status {
			t.Fatalf("%s %s status=%d error=%v", method, path, response.StatusCode, err)
		}
		return string(b)
	}
	const owner = "Bearer owner"
	const listing = "/plugins?agent_id=billing"
	call("GET", listing, "", "", 401)
	if body := call("GET", listing, "", "Bearer foreign", 403); strings.Contains(body, "bff.") {
		t.Error("unauthorized inventory leak")
	}
	call("GET", "/plugins/cards?session_id=s", "", owner, 405)
	call("POST", "/plugins/install?agent_id=billing", manifest, owner, 201)
	body := call("GET", listing, "", owner, 200)
	if strings.Count(body, `"id":"bff.canvas"`) != 3 || !strings.Contains(body, `"health":"unhealthy"`) {
		t.Fatal("lost a distinct version, slot or unhealthy replica")
	}
	if strings.Count(body, `"id":"bff.tool"`) != 1 || !strings.Contains(body, `"id":"bff.runtime"`) || strings.Contains(body, "stale") || !strings.Contains(body, `"extra":1`) || !strings.Contains(body, `"extensions":[{"id":"invoices"}]`) {
		t.Fatal("inventory merge failed")
	}
	view := call("GET", "/sessions/s/stream", "", owner, 200)
	if !strings.Contains(view, "Invoice ready") || !strings.Contains(view, "ui.slot.ready") || strings.Contains(view, "Bearer owner") || lookups.Load() != 1 {
		t.Error("slot not hydrated from live extension")
	}
	call("DELETE", "/plugins/invoices?agent_id=billing", "", owner, 204)
	if installed.Load() {
		t.Error("uninstall did not reach gateway")
	}
}
