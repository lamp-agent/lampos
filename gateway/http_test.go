package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestTimelineCapabilitiesMatchDeployment(t *testing.T) {
	for _, c := range []struct {
		name, driver         string
		runtime, hands, edge bool
	}{
		{"bare_gateway", "postgres", false, false, false},
		{"split_postgres", "postgres", true, true, true},
		{"split_memory", "memory", true, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var cfg Config
			cfg.Storage.Driver = c.driver
			cfg.Edge.Enabled = c.edge
			if c.runtime {
				cfg.RuntimeURL = "http://runtime.test"
			}
			evolutionEnabled := c.runtime && c.driver == "postgres"
			if evolutionEnabled {
				cfg.EvolutionControl = &ownerEvolutionFixture{}
			}
			if c.hands {
				cfg.Hands.URL = "http://hands.test"
			}
			mediaEnabled := c.driver != "memory"
			if mediaEnabled {
				cfg.Providers.Routes = map[providers.Role][]string{
					providers.MediaImage: {"images"}, providers.MediaAudio: {"speech"}, providers.MediaVideo: {"video"},
				}
				cfg.SchedulerURL = "http://scheduler.test"
			}
			mux := http.NewServeMux()
			probes(mux, cfg, Roles{Gateway: true}, func() bool { return true })
			resp := httptest.NewRecorder()
			mux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/v1/system/Capabilities", nil))
			var cap Capabilities
			if err := json.NewDecoder(resp.Body).Decode(&cap); err != nil {
				t.Fatal(err)
			}
			if (cap.Phase >= 17) != c.runtime || (cap.Phase == 28) != c.runtime {
				t.Fatalf("unexpected phase %d", cap.Phase)
			}
			for flag, want := range map[string]bool{
				"plugin_registry": c.runtime, "runtime_extensions": c.runtime, "mcp_server": c.runtime, "a2a": c.runtime, "a2a_push": evolutionEnabled,
				"evolution_lab": evolutionEnabled, "browser_workflow_stats": evolutionEnabled,
				"canvas_revisions": c.runtime, "canvas_user_edits": c.runtime,
				"canvas_tools": c.runtime, "canvas_selection": c.runtime,
				"media_image_generation": mediaEnabled && c.runtime, "media_image_edit": mediaEnabled && c.runtime,
				"media_audio_generation": mediaEnabled && c.runtime, "media_video_jobs": mediaEnabled && c.runtime,
				"session_fork": c.runtime, "session_rewind": c.runtime, "workspace_checkpoints": c.runtime,
				"cloud_workspace_rewind": c.hands, "cloud_workspace_fork": c.hands,
				"edge_workspace_read": c.edge, "edge_workspace_write": c.edge,
				"edge_approved_exec": c.edge, "edge_port_preview": c.edge, "edge_local_workspace_rewind": c.edge,
				"mission_control": c.runtime, "mission_control_stream": c.runtime,
			} {
				if slices.Contains(cap.Available, flag) != want {
					t.Errorf("capability %s, expected %t in %v", flag, want, cap.Available)
				}
			}
		})
	}
}

func TestQuotaFailureSurvivesRuntimeRPCAndTurnCompletion(t *testing.T) {
	for _, err := range []error{brainFailure{Code: "quota_exceeded"}, completedRunError("quota_exceeded")} {
		f := publicFault(err)
		if !errors.Is(err, api.ErrQuotaExceeded) || f.HTTPStatus() != http.StatusTooManyRequests || f.Error() != "quota_exceeded" {
			t.Fatalf("quota error %v returned HTTP %d and code %q", err, f.HTTPStatus(), f.Error())
		}
	}
}

func TestConfiguredGateway(t *testing.T) {
	for _, name := range []string{"lamp.dev.yaml", "lamp.production.example.yaml"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile("../deploy/configs/" + name)
			if err != nil {
				t.Fatal(err)
			}
			overrides := map[string]string{"LAMP_SESSION_CACHE_TTL": "5m", "LAMP_SYNC_CALL_CONTEXT": "false"}
			cfg, err := Load(bytes.NewReader(raw), func(key string) string {
				return overrides[key]
			})
			if err != nil || cfg.CacheTTL != 5*time.Minute || cfg.SyncCallContext {
				t.Fatalf("unexpected configuration: ttl=%v sync=%v err=%v", cfg.CacheTTL, cfg.SyncCallContext, err)
			}

			ready := true
			handler := Handler(cfg, func() bool {
				return ready
			})
			for _, path := range []string{"/healthz", "/readyz", "/v1/system/Capabilities"} {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("%s: HTTP %d", path, rec.Code)
				}
				if path == "/v1/system/Capabilities" {
					var cap Capabilities
					if err := json.NewDecoder(rec.Body).Decode(&cap); err != nil || cap.Phase != 3 || cap.SyncCallContext {
						t.Fatalf("invalid capability response: %+v, err=%v", cap, err)
					}
				}
			}
			ready = false
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("draining gateway: HTTP %d", rec.Code)
			}
		})
	}
}

func TestRejectInvalidConfiguration(t *testing.T) {
	base, err := os.ReadFile("../deploy/configs/lamp.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, extra, ttl string
	}{
		{name: "unknown field", extra: "\nunknown_setting: 1\n"},
		{name: "wildcard approval policy", extra: "\nrequires_approval: ['mail.*']\n"},
		{name: "negative agent quota", extra: "\nquota: {agent_daily_tokens: -1}\n"},
		{name: "second document", extra: "\n---\n{}\n"},
		{name: "missing expiry", ttl: "0s"},
		{name: "negative crash limit", extra: "\ndurable:\n  max_crash_takeovers: -1\n"},
		{name: "negative remote failures", extra: "\ndurable:\n  max_remote_failures: -1\n"},
		{name: "remote failures exceed checkpoint range", extra: "\ndurable:\n  max_remote_failures: 256\n"},
		{name: "unreachable crash limit", extra: "\ndurable:\n  max_crash_takeovers: 2147483647\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(strings.NewReader(string(base)+tc.extra), func(key string) string {
				if key == "LAMP_SESSION_CACHE_TTL" {
					return tc.ttl
				}
				return ""
			})
			if err == nil {
				t.Fatal("expected configuration rejection")
			}
		})
	}
}
