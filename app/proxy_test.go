package app

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrewarmProxyPassesScopedDraftWithoutAdmission(t *testing.T) {
	const route = "/sessions/room/prewarm"
	const draft = `{"draft_text":"write a report","client_timestamp_ms":0}`
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.RequestURI() != "/v1/agent-api"+route ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Idempotency-Key") != "" || string(raw) != draft {
			t.Error("draft modified or forwarded to a different operation")
		}
		// Even an incorrectly cacheable upstream reply must stay ephemeral.
		w.Header().Set("Cache-Control", "public")
		switch r.Header.Get("Authorization") {
		case "Bearer owner":
			w.WriteHeader(204)
		case "Bearer other":
			w.WriteHeader(404)
		case "":
			if r.Header.Get("X-Lamp-App-Key") != "app" || r.Header.Get("X-Lamp-User-ID") != "owner" ||
				r.Header.Get("X-Lamp-Actor-ID") != "member" || r.Header.Get("X-Lamp-Actor-Type") != "HUMAN" {
				t.Error("lost business participant")
			}
			w.WriteHeader(204)
		default:
			t.Error("unexpected credentials")
		}
	}))
	defer up.Close()
	server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	before := server.store.local.Stats()
	for _, tc := range []struct {
		method, credential string
		status             int
	}{
		{"POST", "", 401}, {"GET", "owner", 405}, {"POST", "owner", 204}, {"POST", "other", 404}, {"POST", "app", 204},
	} {
		req := httptest.NewRequest(tc.method, "/bff/v1"+route, strings.NewReader(draft))
		req.Header.Set("Content-Type", "application/json")
		if tc.credential == "app" {
			req.Header.Set("X-Lamp-App-Key", "app")
			req.Header.Set("X-Lamp-User-ID", "owner")
			req.Header.Set("X-Lamp-Actor-ID", "member")
			req.Header.Set("X-Lamp-Actor-Type", "HUMAN")
		} else if tc.credential != "" {
			req.Header.Set("Authorization", "Bearer "+tc.credential)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		if w.Code != tc.status || tc.method == "POST" && w.Header().Get("Cache-Control") != "no-store" || tc.status == 204 && w.Body.Len() != 0 {
			t.Fatalf("prewarm response %d, expected %d and a non-cacheable POST", w.Code, tc.status)
		}
	}
	after := server.store.local.Stats()
	if calls.Load() != 3 || after.TxStats.GetWrite() != before.TxStats.GetWrite() {
		t.Error("prewarm admitted an extra request or wrote to the UI journal")
	}
}

func TestPrewarmProxyCancelsWithComposer(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	started, canceled := make(chan struct{}), make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-ctx.Done():
		}
	}))
	defer up.Close()
	server, err := Open(ctx, Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req := httptest.NewRequestWithContext(requestCtx, "POST", "/bff/v1/sessions/s/prewarm", strings.NewReader(`{"draft_text":"draft","client_timestamp_ms":1}`))
	req.Header.Set("Authorization", "Bearer owner")
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeHTTP(httptest.NewRecorder(), req)
	}()
	select {
	case <-started:
		cancel()
	case <-ctx.Done():
		t.Fatal("prewarm did not reach gateway")
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("gateway request survived caller cancellation")
	}
	<-done
}

func TestEdgeOwnerProxyRoutes(t *testing.T) {
	var upstreamRequests int
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamRequests++
		if r.Header.Get("Authorization") != "Bearer owner" || r.Header.Get("X-Expected-Path") != r.URL.RequestURI() {
			t.Errorf("wrong owner or destination on %s", r.URL.Path)
		}
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(204)
	}))
	defer up.Close()
	server, err := Open(context.Background(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	const session = "/sessions/s/edge-mount"
	for _, row := range []struct{ method, path string }{
		{"POST", "/edge/pair/lookup"}, {"POST", "/edge/pair/approve"}, {"GET", "/edge/devices"},
		{"DELETE", "/edge/devices/d"}, {"DELETE", "/edge/devices/d/mounts/m"},
		{"GET", session}, {"PUT", session}, {"DELETE", session},
		{"GET", "/mission-control"}, {"GET", "/mission-control/stream"}, {"GET", "/sessions/s/checkpoints"}, {"POST", "/sessions/s/rewind"},
		{"POST", "/sessions/s/fork"}, {"POST", "/sessions/s/rewind/preview"}, {"GET", "/sessions/s/timeline-operations/op"}, {"DELETE", "/sessions/s/timeline-operations/op"},
		{"DELETE", "/sessions/s/timeline-operations/op?acknowledge_uncertain_workspace=true"},
	} {
		req := httptest.NewRequest(row.method, "/bff/v1"+row.path, nil)
		req.Header.Set("X-Expected-Path", "/v1/agent-api"+row.path)
		rw := httptest.NewRecorder()
		server.ServeHTTP(rw, req)
		if rw.Code != 401 {
			t.Fatalf("anonymous %s: %d", row.path, rw.Code)
		}
		req.Header.Set("Authorization", "Bearer owner")
		rw = httptest.NewRecorder()
		server.ServeHTTP(rw, req)
		if rw.Code != 204 || rw.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("authenticated %s: %d", row.path, rw.Code)
		}
	}
	for _, route := range []string{"/edge/connect", "/edge/pair/start", "/edge/pair/poll", "/edge/devices/d/exec"} {
		req := httptest.NewRequest("POST", "/bff/v1"+route, nil)
		req.Header.Set("Authorization", "Bearer owner")
		rw := httptest.NewRecorder()
		server.ServeHTTP(rw, req)
		if rw.Code != 404 {
			t.Fatalf("unexpected route %s: %d", route, rw.Code)
		}
	}
	if upstreamRequests != 17 {
		t.Fatalf("got %d upstream requests", upstreamRequests)
	}
}

func TestStudioAndDiscoveryProxyRoutes(t *testing.T) {
	const (
		loginPath         = "/v1/auth/oidc/example/login"
		callbackPath      = "/v1/auth/oidc/example/callback"
		connectorCallback = "/v1/connectors/github/callback"
		providerURL       = "https://login.example.test/authorize?state=example"
		coreBody          = `{"expected_version":0,"content":"# Identity\nExample"}`
		installPath       = "/mcp/catalog/github/install"
		installBody       = `{"endpoint":"https://mcp.example.test/github","agent_ids":["dot-default"]}`
	)
	requestBodies := map[string]string{
		"POST /skills/import":     `{"name":"brief","content":"# Brief","overwrite":false}`,
		"PUT /memory/core":        coreBody,
		"POST /inbox/act/approve": `{"expected_action_hash":"abc"}`,
		"POST /memory/evidence":   `{"memory_id":"m1","modality":"artifact_chunk","artifact_uri":"artifact://notes"}`,
		"POST " + installPath:     installBody,
	}
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.RequestURI() != r.Header.Get("X-Expected-URI") || r.Method != r.Header.Get("X-Expected-Method") {
			t.Errorf("upstream got %s %s", r.Method, r.URL.RequestURI())
		}
		auth := "Bearer owner"
		if strings.HasPrefix(r.URL.Path, "/v1/auth/oidc/") || r.URL.Path == connectorCallback {
			auth = ""
		}
		if r.Header.Get("Authorization") != auth {
			t.Errorf("upstream credentials on %s", r.URL.Path)
		}
		if body, ok := requestBodies[r.Method+" "+strings.TrimPrefix(r.URL.Path, "/v1/agent-api")]; ok {
			got, err := io.ReadAll(r.Body)
			if err != nil || string(got) != body || r.Header.Get("Content-Type") != "application/json" {
				t.Errorf("request body changed at the BFF for %s", r.URL.Path)
			}
		}
		if r.Method == http.MethodPut && r.URL.Path == "/v1/agent-api/triggers/trigger-1" && r.Header.Get("If-Match") != `"7"` {
			t.Error("trigger revision precondition lost at the BFF")
		}
		if r.URL.Path == "/v1/agent-api/inbox/act/approve" && r.Header.Get("Idempotency-Key") != "decision" {
			t.Error("approval idempotency key lost at the BFF")
		}
		w.Header().Set("Cache-Control", "no-store")
		switch r.URL.Path {
		case loginPath:
			http.SetCookie(w, &http.Cookie{Name: "oidc-proof", Value: "example", Path: "/", HttpOnly: true})
			http.Redirect(w, r, providerURL, http.StatusFound)
		case connectorCallback:
			if c, err := r.Cookie("lamp_oauth_connectors_example"); err != nil || c.Value != "proof" {
				t.Error("connector proof cookie lost at the BFF")
			}
			w.WriteHeader(http.StatusNoContent)
		case callbackPath:
			if c, err := r.Cookie("oidc-proof"); err != nil || c.Value != "example" {
				t.Error("OIDC proof cookie lost at the BFF")
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer up.Close()
	server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	const agent = "/v1/agent-api"
	const root = "/v1"
	routes := []struct {
		method, path, prefix string
		public               bool
	}{
		{"GET", "/memory/core?agent_id=dot-default", agent, false},
		{"PUT", "/memory/core", agent, false},
		{"GET", "/memory/core/export?format=soul_md", agent, false},
		{"POST", "/memory/core/import", agent, false},
		{"GET", "/memory/items?q=search+terms&kind=FACT&limit=10", agent, false},
		{"POST", "/memory/items", agent, false},
		{"POST", "/memory/items/item-1/correct", agent, false},
		{"GET", "/memory/items/item-1/uses?history=true", agent, false},
		{"DELETE", "/memory/items/item-1", agent, false},
		{"DELETE", "/memory/items/item-1?history=true", agent, false},
		{"GET", "/memory/graph?q=project", agent, false},
		{"POST", "/memory/consolidate", agent, false},
		{"POST", "/memory/evidence", agent, false},
		{"GET", "/memory/evidence?memory_id=m1", agent, false},
		{"GET", "/memory/m1/evidence", agent, false},
		{"GET", "/inbox?status=PENDING_APPROVAL&limit=20", agent, false},
		{"GET", "/inbox/metrics", agent, false},
		{"POST", "/inbox/act/approve", agent, false},
		{"POST", "/inbox/act/dismiss", agent, false},
		{"GET", "/triggers", agent, false},
		{"POST", "/triggers", agent, false},
		{"GET", "/triggers/trigger-1", agent, false},
		{"PUT", "/triggers/trigger-1", agent, false},
		{"DELETE", "/triggers/trigger-1", agent, false},
		{"POST", "/triggers/trigger-1/events", agent, false},
		{"GET", "/connectors", root, false},
		{"POST", "/connectors/github/authorize", root, false},
		{"GET", "/connectors/github/callback?state=example&code=fixture", root, true},
		{"DELETE", "/connectors/connection-1", root, false},
		{"GET", "/mcp/catalog", agent, false},
		{"POST", "/skills/import?preview=true", agent, false},
		{"POST", "/skills/import", agent, false},
		{"POST", installPath, agent, false},
		{"DELETE", installPath, agent, false},
		{"GET", "/channels", agent, false},
		{"GET", "/orgs", root, false},
		{"POST", "/orgs", root, false},
		{"GET", "/orgs/org-1/members", root, false},
		{"PUT", "/orgs/org-1/members/user-1", root, false},
		{"DELETE", "/orgs/org-1/members/user-1", root, false},
		{"GET", "/auth/oidc/providers", root, true},
		{"GET", "/auth/oidc/example/login?provider_hint=example", root, true},
		{"GET", "/auth/oidc/example/callback?state=example&code=fixture", root, true},
	}
	for _, row := range routes {
		t.Run(row.method+" "+row.path, func(t *testing.T) {
			bffPath := "/bff/v1" + row.path
			path, _, _ := strings.Cut(row.path, "?")
			if got := upstreamPath("/bff/v1" + path); got != row.prefix+path {
				t.Fatalf("upstreamPath(%q) = %q, want %q", path, got, row.prefix+path)
			}
			if !row.public {
				w := httptest.NewRecorder()
				server.ServeHTTP(w, httptest.NewRequest(row.method, bffPath, nil))
				if w.Code != http.StatusUnauthorized {
					t.Fatalf("anonymous request got %d", w.Code)
				}
			}
			body := requestBodies[row.method+" "+path]
			req := httptest.NewRequest(row.method, bffPath, strings.NewReader(body))
			req.Header.Set("X-Expected-URI", row.prefix+row.path)
			req.Header.Set("X-Expected-Method", row.method)
			if body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			if row.method == http.MethodPut && path == "/triggers/trigger-1" {
				req.Header.Set("If-Match", `"7"`)
			}
			if path == "/inbox/act/approve" {
				req.Header.Set("Idempotency-Key", "decision")
			}
			if row.prefix+path == callbackPath {
				req.AddCookie(&http.Cookie{Name: "oidc-proof", Value: "example"})
			}
			if row.prefix+path == connectorCallback {
				req.AddCookie(&http.Cookie{Name: "lamp_oauth_connectors_example", Value: "proof"})
			}
			if !row.public {
				req.Header.Set("Authorization", "Bearer owner")
			}
			w := httptest.NewRecorder()
			server.ServeHTTP(w, req)
			status := http.StatusNoContent
			if row.prefix+path == loginPath {
				status = http.StatusFound
				if w.Header().Get("Location") != providerURL || !strings.Contains(w.Header().Get("Set-Cookie"), "oidc-proof=example") {
					t.Fatal("OIDC login redirect or proof cookie lost at the BFF")
				}
			}
			if w.Code != status || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("got status %d and cache control %q, want %d and no-store", w.Code, w.Header().Get("Cache-Control"), status)
			}
		})
	}
	if got := int(calls.Load()); got != len(routes) {
		t.Fatalf("got %d upstream calls, want %d", got, len(routes))
	}
}

func TestInboxMetricsOwnerProjection(t *testing.T) {
	const body = `{"proposed":1,"pending":1,"adoption_rate":null,"verified_rate":null}`
	const path = "/bff/v1/inbox/metrics"
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/v1/agent-api/inbox/metrics" {
			t.Errorf("unexpected metrics request %s %s", r.Method, r.URL.RequestURI())
		}
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		switch r.Header.Get("Authorization") {
		case "Bearer owner":
			_, _ = io.WriteString(w, body)
		case "Bearer revoked":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"code":"forbidden","detail":"private detail"}`)
		default:
			t.Error("unexpected credential at gateway")
		}
	}))
	defer up.Close()
	server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, tc := range []struct {
		method, auth string
		status       int
	}{
		{"GET", "", http.StatusUnauthorized},
		{"POST", "Bearer owner", http.StatusMethodNotAllowed},
		{"GET", "Bearer owner", http.StatusOK},
		{"GET", "Bearer revoked", http.StatusForbidden},
	} {
		request := httptest.NewRequest(tc.method, path, nil)
		if tc.auth != "" {
			request.Header.Set("Authorization", tc.auth)
		}
		response := httptest.NewRecorder()
		server.ServeHTTP(response, request)
		if response.Code != tc.status || strings.Contains(response.Body.String(), "private detail") {
			t.Fatalf("%s: status %d, expected %d and a sanitized response", tc.method, response.Code, tc.status)
		}
		if tc.status == http.StatusOK && (response.Body.String() != body || !strings.Contains(response.Header().Get("Cache-Control"), "no-store")) {
			t.Fatal("owner counts, null rates or cache policy changed at the BFF")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("got %d gateway requests", calls.Load())
	}
}

func TestConsumerProxyInjectsOwnedDirectivesAndRewritesOnlyRoutingFields(t *testing.T) {
	const auth = "Bearer fixture"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != auth {
			t.Error("missing caller identity")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/agent-api/sessions/s/runs/r/previews/42/open":
			w.Header().Set("Cache-Control", "no-store")
			io.WriteString(w, `{"url":"https://signed.preview.example/","expires_at":"2026-11-30T00:00:00Z"}`)
		case "/v1/agent-api/sessions/s/messages":
			var in struct {
				Text, Directives string
				Response         string `json:"response_directives"`
				Overrides        map[string]json.RawMessage
			}
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Text != "hello" || in.Response != responseDirectives || in.Overrides["response_directives"] != nil {
				t.Errorf("request caps or directives %v %+v", err, in)
			}
			w.WriteHeader(202)
			io.WriteString(w, `{"session_id":"s","run_id":"r","stream_url":"/v1/agent-api/sessions/s/stream"}`)
		case "/v1/agent-api/sessions/s/events":
			io.WriteString(w, `[{"id":"user","role":"user","text":"ordinary <lamp-file> text"},{"id":"assistant","role":"assistant","text":"raw <lamp-file id='a'/>"},{"id":"call","role":"assistant","text":"call speech","call":{"call_id":"c"}},{"id":"tool","role":"assistant","modality":"TOOL","tool":{"ToolCalls":[{"ID":"call-id","Name":"lookup","Arguments":"?ticket=SECRET_SENTINEL"}],"Parts":[{"Text":"SECRET_SENTINEL"}]}},{"id":"result","role":"tool","modality":"TOOL","text":"SECRET_SENTINEL","tool":{"ToolCallID":"call-id","Parts":[{"Text":"Bearer SECRET_SENTINEL"}]},"private":"SECRET_SENTINEL"},{"id":"internal","role":"system","text":"SECRET_SENTINEL"},{"role":"user","media":[{"uri":"https://bad.invalid?ticket=SECRET_SENTINEL","mime":"image/png"}]}]`)
		default:
			t.Errorf("unexpected upstream path %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()
	a, err := Open(context.Background(), Config{GatewayURL: upstream.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	request := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		a.ServeHTTP(rec, r)
		return rec
	}
	rec := request("POST", "/bff/v1/sessions/s/messages", `{"text":"hello","response_directives":"arbitrary","overrides":{"response_directives":"arbitrary"}}`)
	if rec.Code != 202 || !strings.Contains(rec.Body.String(), "/bff/v1/sessions/s/stream") {
		t.Fatal(rec.Code, rec.Body)
	}
	rec = request("GET", "/bff/v1/sessions/s/events", "")
	if rec.Code != 200 || strings.Contains(rec.Body.String(), "raw ") || strings.Contains(rec.Body.String(), "SECRET_SENTINEL") || !strings.Contains(rec.Body.String(), `"ToolCallID":"call-id"`) || !strings.Contains(rec.Body.String(), `"Name":"lookup"`) || !strings.Contains(rec.Body.String(), "ordinary") || !strings.Contains(rec.Body.String(), "call speech") {
		t.Fatal(rec.Code, rec.Body)
	}
	rec = request("POST", "/bff/v1/sessions/s/runs/r/previews/42/open", "")
	if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || !strings.Contains(rec.Body.String(), "signed.preview.example") {
		t.Fatal(rec.Code, rec.Body)
	}
	for _, path := range []string{"/bff/v1/internal/rpc", "/bff/v1/sessions/..%2finternal/control", "/bff/v1/sessions/s/history", "/bff/v1/me/dot/messages", "/bff/v1/sessions/s/runs/r/tool-results/lookup"} {
		rec = request("GET", path, "")
		if rec.Code < 400 {
			t.Fatal("unexpected route admitted", path)
		}
	}
}
