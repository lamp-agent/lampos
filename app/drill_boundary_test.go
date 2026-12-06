package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience"
)

func TestBFFRejectsDrillMarkersBeforeGatewayOrView(t *testing.T) {
	var sent atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent.Add(1) }))
	t.Cleanup(up.Close)
	bff, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bff.Close() })
	for _, name := range []string{resilience.ChaosTokenHeader, resilience.DrillRunHeader, resilience.TrafficClassHeader} {
		req := httptest.NewRequest(http.MethodPost, "/bff/v1/rooms/live/messages", nil)
		req.Header.Set("Authorization", "Bearer live-business-viewer")
		req.Header[name] = []string{"", "drill_marker"}
		w := httptest.NewRecorder()
		bff.ServeHTTP(w, req)
		var problem fault.Envelope
		if w.Code != http.StatusForbidden || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Category != fault.PolicyViolation || sent.Load() != 0 {
			t.Fatalf("%s: status %d, fault %s, downstream requests %d", name, w.Code, problem.Category, sent.Load())
		}
	}
	for _, path := range []string{"/bff/v1/sessions/test/messages", "/bff/v1/computer/wake"} {
		req := httptest.NewRequest("POST", path, strings.NewReader(`{"text":"test","traffic_class":"DRILL_SHADOW"}`))
		req.Header.Set("Authorization", "Bearer viewer")
		w := httptest.NewRecorder()
		bff.ServeHTTP(w, req)
		if w.Code != 403 || !strings.Contains(w.Body.String(), "POLICY_VIOLATION") || sent.Load() != 0 {
			t.Fatalf("%s returned %d calls=%d", path, w.Code, sent.Load())
		}
	}

}
