package app

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestShadowViewerNeverEntersBusinessProjection(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/agent-api/sessions/s" {
			t.Error("business projection reached an upstream data route", r.URL.Path)
		}
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		writeJSON(w, map[string]any{"id": "s", "viewer": api.SessionViewer{TenantID: "drill_local", UserID: "drill_actor"}})
	}))
	defer upstream.Close()
	bff, err := Open(t.Context(), Config{GatewayURL: upstream.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	check := func(path string, wantCalls int32) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer viewer")
		res := httptest.NewRecorder()
		bff.ServeHTTP(res, req)
		if res.Code != http.StatusForbidden || calls.Load() != wantCalls {
			t.Errorf("got status %d after %d gateway calls, want 403 after %d", res.Code, calls.Load(), wantCalls)
		}
	}
	check("/bff/v1/sessions/s/snapshot?CHaOS_TOKEN=&chaos_token=x", 0)
	check("/bff/v1/sessions/s/snapshot", 1)
}
