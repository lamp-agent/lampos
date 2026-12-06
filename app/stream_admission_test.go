package app

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/admission"
)

func TestBFFProjectionChargesVerifiedViewerTenant(t *testing.T) {
	var upstream atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		if r.URL.Path == "/v1/agent-api/sessions/session" {
			writeJSON(w, map[string]any{"id": "session", "viewer": api.SessionViewer{TenantID: "museum", UserID: "visitor"}})
			return
		}
		upstream.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer gateway.Close()
	a, err := Open(t.Context(), Config{GatewayURL: gateway.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	a.streams, err = admission.NewStreamGate(admission.StreamLimits{Process: 4, Tenant: 1, Owner: 4})
	if err != nil {
		t.Fatal(err)
	}
	occupied, err := a.streams.Acquire(api.Scope{TenantID: "museum", UserID: "other"}, admission.MediaStream)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/bff/v1/sessions/session/stream", nil)
	req.Header.Set("Authorization", "Bearer fixture")
	req.Header.Set("X-Lamp-Tenant-ID", "unrelated")
	w := httptest.NewRecorder()
	a.ServeHTTP(w, req)
	occupied.Release()
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || upstream.Load() != 0 {
		t.Fatalf("tenant cap: status=%d upstream opens=%d", w.Code, upstream.Load())
	}
	w = httptest.NewRecorder()
	a.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable || upstream.Load() != 1 {
		t.Fatalf("after release: status=%d upstream opens=%d", w.Code, upstream.Load())
	}
	// A failed upstream open also returns its local reservation.
	free, err := a.streams.Acquire(api.Scope{TenantID: "museum", UserID: "next"}, admission.MediaStream)
	if err != nil {
		t.Fatal(err)
	}
	free.Release()
}
