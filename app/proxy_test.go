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
