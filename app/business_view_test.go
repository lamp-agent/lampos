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

func TestPasswordlessProxyPreservesOriginRestrictions(t *testing.T) {
	got := make(chan http.Header, 1)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/auth/passwordless" {
			t.Error("incorrect login route")
		}
		got <- r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer gw.Close()
	bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	for _, tc := range []struct{ peer, prior, want string }{
		{"192.0.2.9:443", "127.0.0.1", "127.0.0.1, 192.0.2.9"},
		{"127.0.0.1:443", "192.0.2.3", "192.0.2.3, 127.0.0.1"},
		{"127.0.0.1:443", "", "127.0.0.1"},
		{"missing-network-peer", "", "unknown"},
	} {
		r := httptest.NewRequest("POST", "http://localhost/bff/v1/auth/passwordless", nil)
		r.RemoteAddr = tc.peer
		if tc.prior != "" {
			r.Header.Set("X-Forwarded-For", tc.prior)
			r.Header.Set("X-Forwarded-Host", "external.example")
			r.Header.Set("Forwarded", "for="+tc.prior)
			r.Header.Set("X-Real-IP", tc.prior)
		}
		w := httptest.NewRecorder()
		bff.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("login proxy status %d", w.Code)
		}
		h := <-got
		if h.Get("X-Forwarded-For") != tc.want || tc.prior != "" && (h.Get("Forwarded") == "" || h.Get("X-Real-IP") != tc.prior || !strings.Contains(strings.Join(h.Values("X-Forwarded-Host"), ","), "external.example")) {
			t.Error("login source restriction lost")
		}
	}
}

func TestBusinessViewUsesVerifiedActorForHydrationAndReplay(t *testing.T) {
	const base = "/v1/agent-api/sessions/room"
	const rawKey = "business-key-kept-on-application-server"
	var revoked atomic.Bool
	var exchanges atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/agent-api/auth/token" {
			if r.Method != http.MethodPost || r.Header.Get("X-Lamp-App-Key") != rawKey || r.Header.Get("X-Lamp-Actor-ID") != "alex" || r.Header.Get("X-Lamp-User-ID") != "group" || r.Header.Get("Authorization") != "" {
				t.Error("invalid application exchange")
			}
			exchanges.Add(1)
			writeJSON(w, map[string]string{"access_token": "verified-human", "token_type": "Bearer"})
			return
		}
		if r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("raw key forwarded to reader")
			http.Error(w, "unexpected credential", 400)
			return
		}
		viewer := api.SessionViewer{TenantID: "app.shop", UserID: "group", AppID: "shop", ActorID: "alex", ActorType: "HUMAN"}
		switch r.Header.Get("Authorization") {
		case "Bearer verified-human":
			if revoked.Load() {
				http.Error(w, "room unavailable", 403)
				return
			}
		case "Bearer same-name-agent":
			viewer.ActorType = "AGENT"
		case "Bearer other-human":
			viewer.ActorID = "blair"
		default:
			http.Error(w, "bad token", 401)
			return
		}
		switch r.URL.Path {
		case base:
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			writeJSON(w, map[string]any{"id": "room", "app_id": "shop", "viewer": viewer})
		case base + "/stream":
			w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
			w.Header().Set("Content-Type", "text/event-stream")
			d, _ := json.Marshal(map[string]any{"seq_no": 1, "type": "agent.message.delta", "run_id": "run", "session_id": "room", "data": map[string]any{"text": `<lamp-card type="entity-detail" ref="case" />`}})
			fmt.Fprintf(w, "id: 1\ndata: %s\n\n", d)
		default:
			http.NotFound(w, r)
		}
	}))
	defer gw.Close()
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q enrichers.BusinessQuery
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.AppID != "shop" || q.TenantID != "app.shop" || q.UserID != "group" || q.ActorID != "alex" || q.ActorType != "HUMAN" || q.SessionID != "room" || q.RunID != "run" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("incorrect resolver authority")
		}
		writeJSON(w, enrichers.BusinessCard{Title: "For Alex (human)"})
	}))
	defer business.Close()
	bff, err := Open(t.Context(), Config{ViewDir: t.TempDir(), GatewayURL: gw.URL, BusinessRPCURL: business.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	host := httptest.NewServer(bff)
	defer host.Close()
	call := func(method, path string, h http.Header, want int) string {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), method, host.URL+"/bff/v1"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header = h.Clone()
		resp, err := host.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		content, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s %s status %d, read error %v", method, path, resp.StatusCode, err)
		}
		return string(content)
	}
	raw := http.Header{}
	raw.Set("X-Lamp-App-Key", rawKey)
	raw.Set("X-Lamp-User-ID", "group")
	raw.Set("X-Lamp-Actor-ID", "alex")
	if !strings.Contains(call("POST", "/auth/token", raw, 200), "verified-human") {
		t.Fatal("missing exchange result")
	}
	stream := call("GET", "/sessions/room/stream", raw, 200)
	if !strings.Contains(stream, "For Alex (human)") || exchanges.Load() != 2 {
		t.Fatal("missing authenticated card or key exchange")
	}
	bearer := func(token string) http.Header { return http.Header{"Authorization": {"Bearer " + token}} }
	for _, route := range []string{"/view", "/snapshot"} {
		path := "/sessions/room" + route
		view := call("GET", path, bearer("verified-human"), 200)
		if !strings.Contains(view, "For Alex (human)") || strings.Contains(view, rawKey) || strings.Contains(view, "verified-human") {
			t.Fatal("invalid persisted view")
		}
		for _, token := range []string{"other-human", "same-name-agent"} {
			if strings.Contains(call("GET", path, bearer(token), 200), "For Alex (human)") {
				t.Fatal("cross-actor replay")
			}
		}
	}
	raw.Set("Authorization", "Bearer verified-human")
	call("GET", "/sessions/room/view", raw, 401)
	if exchanges.Load() != 2 {
		t.Fatal("mixed credentials exchanged")
	}
	revoked.Store(true)
	call("GET", "/sessions/room/snapshot", bearer("verified-human"), 403)
}
