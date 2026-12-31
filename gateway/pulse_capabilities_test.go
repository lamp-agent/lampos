package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

func pulseGoogleFixture(scopes ...string) ConnectorOAuthConfig {
	return ConnectorOAuthConfig{Provider: "google", ClientID: "fixture", ClientSecretEnv: "GOOGLE_OAUTH_SECRET",
		RedirectURL: "https://example.test/v1/connectors/google/callback", Scopes: scopes}
}

func TestPulseDeploymentCapabilities(t *testing.T) {
	google := pulseGoogleFixture(googleScope+"gmail.readonly", googleScope+"gmail.send")
	relay := google
	relay.BaseURL = "https://example.test"
	for _, tc := range []struct {
		name, driver             string
		local, remote, scheduler bool
		google                   ConnectorOAuthConfig
		want                     []string
	}{
		{"combined_memory", "memory", true, false, false, ConnectorOAuthConfig{}, []string{"pulse_config_only"}},
		{"split_memory_no_editor", "memory", false, true, false, ConnectorOAuthConfig{}, nil},
		{"missing_runtime", "postgres", false, false, true, google, nil},
		{"missing_scheduler", "postgres", false, true, false, google, nil},
		{"local_scheduler", "postgres", true, false, false, ConnectorOAuthConfig{}, []string{"pulse_triggers"}},
		{"write_only_scope", "postgres", true, false, false, pulseGoogleFixture(googleScope + "gmail.send"), []string{"pulse_triggers"}},
		{"custom_relay", "postgres", true, false, false, relay, []string{"pulse_triggers"}},
		{"split_google_subset", "postgres", false, true, true, google, []string{"pulse_triggers", "pulse_personal_snapshots"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Storage: StorageConfig{Driver: tc.driver}}
			if tc.remote {
				cfg.RuntimeURL = "https://runtime.test"
			}
			if tc.scheduler {
				cfg.SchedulerURL = "https://scheduler.test"
			}
			if tc.google.Provider != "" {
				cfg.Connectors = []ConnectorOAuthConfig{tc.google}
			}
			mux := http.NewServeMux()
			probes(mux, cfg, Roles{Gateway: true, Harness: tc.local}, func() bool { return true })
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/system/Capabilities", nil))
			var got Capabilities
			if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &got) != nil {
				t.Fatalf("invalid deployment report: HTTP %d", w.Code)
			}
			for _, key := range []string{"proactive_inbox", "proactive_inbox_metrics", "memory_evidence"} {
				if slices.Contains(got.Available, key) != (tc.local || tc.remote) {
					t.Fatalf("unexpected %q in %v", key, got.Available)
				}
			}
			for _, key := range []string{"pulse_config_only", "pulse_triggers", "pulse_personal_snapshots"} {
				if slices.Contains(got.Available, key) != slices.Contains(tc.want, key) {
					t.Fatalf("unexpected %q in %v", key, got.Available)
				}
			}
		})
	}
}

// Registration stops at the scheduler boundary. It must not contact OAuth.
type pulseEnrollmentRecorder struct {
	pulse.Control
	calls int
}

func (c *pulseEnrollmentRecorder) Create(_ context.Context, _ pulse.Caller, spec pulse.Spec) (pulse.Trigger, error) {
	c.calls++
	return pulse.Trigger{Spec: spec, ID: "scheduled", Revision: 1}, nil
}

func (c *pulseEnrollmentRecorder) Update(_ context.Context, _ pulse.Caller, id string, rev int64, spec pulse.Spec) (pulse.Trigger, error) {
	c.calls++
	return pulse.Trigger{Spec: spec, ID: id, Revision: rev + 1}, nil
}

func TestPulseSnapshotAdmissionMatchesConfiguredRead(t *testing.T) {
	recorder := &pulseEnrollmentRecorder{}
	s := &service{roles: Roles{Gateway: true}, pulse: recorder, access: studioAccess(),
		config: Config{Storage: StorageConfig{Driver: "postgres"}, Connectors: []ConnectorOAuthConfig{pulseGoogleFixture(googleScope + "gmail.readonly")}}}
	mux := http.NewServeMux()
	s.mountPulse(mux)
	for method, success := range map[string]int{http.MethodPost: http.StatusCreated, http.MethodPut: http.StatusOK} {
		for _, tc := range []struct {
			kind   string
			status int
		}{
			{"unsupported", http.StatusBadRequest},
			{pulse.SnapshotCalendar, http.StatusForbidden},
			{pulse.SnapshotGmail, success},
		} {
			spec := pulse.Spec{SessionID: newUUID(), AgentID: api.DefaultAgentID, Kind: pulse.Cron, Cron: "0 9 * * *", Instruction: "Brief me",
				Snapshot: &pulse.Snapshot{ConnectionID: newUUID(), Kind: tc.kind}}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			path := agentAPIPrefix + "/triggers"
			if method == http.MethodPut {
				path += "/scheduled"
			}
			req := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
			req.Header.Set("Authorization", "Bearer owner")
			req.Header.Set("Content-Type", "application/json")
			if method == http.MethodPut {
				req.Header.Set("If-Match", `"1"`)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("%s %s got HTTP %d, want %d", method, tc.kind, w.Code, tc.status)
			}
		}
	}
	if recorder.calls != 2 {
		t.Fatalf("scheduler called %d times, want only the two supported reads", recorder.calls)
	}
}
