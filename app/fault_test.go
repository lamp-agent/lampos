package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/fault"
)

func TestBFFUpstreamFailureOmitsPrivateDetails(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		code   string
	}{
		{500, `{"code":"private_sql_code","message":"secret query on private.internal"}`, "internal_error"},
		{403, `private.internal denied the request`, "forbidden"},
		{409, `{"code":"agent_revision_changed","message":"private message"}`, "agent_revision_changed"},
		{409, `{"code":"trigger_pending_events","message":"private event"}`, "trigger_pending_events"},
		{412, `{"code":"app_revision_changed","message":"private app"}`, "app_revision_changed"},
		{428, `{"code":"app_revision_required","message":"private app"}`, "app_revision_required"},
		{503, `{"code":"runtime_unavailable","detail":"private stack"}`, "runtime_unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Debug", "private.internal:5432")
				w.Header().Set("Trailer", "X-Diagnostic")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
				w.Header().Set("X-Diagnostic", "private trailer")
			}))
			defer up.Close()
			server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			w := httptest.NewRecorder()
			server.ServeHTTP(w, httptest.NewRequest("GET", "/bff/v1/me", nil))
			var e fault.Envelope
			if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
				t.Fatal(err)
			}
			response := w.Result()
			defer response.Body.Close()
			if w.Code != tc.status || e.Code != tc.code || len(e.TraceID) != 32 || e.TraceID != w.Header().Get("X-Lamp-Trace-Id") ||
				strings.Contains(w.Body.String(), "private") || response.Header.Get("X-Debug") != "" || len(response.Trailer) != 0 {
				t.Fatal(w.Code, e, response.Header, response.Trailer)
			}
		})
	}
}

func TestBFFCanvasConflictCarriesOnlyThePublishedMergeContext(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"code":"CONFLICT","current_revision":3,"start_line":1,"end_line":2,"lines":["first","second"],"internal":"private diagnostics"}`)
	}))
	defer up.Close()
	server, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	r := httptest.NewRequest(http.MethodPut, "/bff/v1/canvases/doc?session_id=room", strings.NewReader(`{"content":"updated"}`))
	r.Header.Set("Authorization", "Bearer editor")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), `"lines":["first","second"]`) || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Code, w.Body)
	}
}
