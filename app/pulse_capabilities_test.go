package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPulseCapabilityRelay(t *testing.T) {
	const path = "/v1/system/Capabilities"
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"configuration_only", http.StatusOK, `{"available":["pulse_config_only"]}`},
		{"scheduled", http.StatusOK, `{"available":["pulse_triggers","pulse_personal_snapshots"]}`},
		{"unavailable", http.StatusServiceUnavailable, `{"code":"draining"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != path || r.Method != http.MethodGet {
					t.Errorf("unexpected capability route %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer up.Close()
			bff, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer bff.Close()
			w := httptest.NewRecorder()
			bff.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/bff"+path, nil))
			if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("capability relay mismatch: HTTP %d %s", w.Code, w.Body)
			}
			if tc.status == http.StatusOK {
				if w.Body.String() != tc.body {
					t.Fatalf("capability set changed: %s", w.Body)
				}
				return
			}
			// The shared fault contract normalizes upstream errors.
			var problem struct {
				Code      string          `json:"code"`
				Available json.RawMessage `json:"available"`
			}
			if json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Code != "draining" || problem.Available != nil {
				t.Fatalf("unexpected error response: %s", w.Body)
			}
		})
	}
}
