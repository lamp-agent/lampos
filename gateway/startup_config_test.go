package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/providers"
)

func TestStorageDriverRejectsMySQL(t *testing.T) {
	_, err := Load(strings.NewReader("storage: {driver: mysql}"), func(string) string { return "" })
	if err == nil || !strings.Contains(err.Error(), "unsupported storage.driver \"mysql\": use postgres or memory") {
		t.Fatalf("expected available storage drivers in validation error, got %v", err)
	}
}

func TestLocalVoicePreset(t *testing.T) {
	file, err := os.Open(filepath.Join("..", "deploy", "configs", "lamp.voice-local.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	emptyEnv := func(string) string { return "" }
	cfg, err := Load(file, emptyEnv)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidateStart(Roles{Gateway: true, Harness: true, Realtime: true}, emptyEnv); err != nil {
		t.Fatal(err)
	}
	clients, err := newClients(cfg.Providers, emptyEnv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clients.realtimeFor(t.Context(), providers.DotRealtime); err != nil {
		t.Fatal(err)
	}
	route := cfg.Providers.Routes[providers.DotRealtime]
	if len(route) != 1 {
		t.Fatalf("unexpected realtime route %v", route)
	}
	call := cfg.Providers.Endpoints[route[0]]
	if call.Protocol != "composed-sts" {
		t.Fatalf("unexpected call protocol %q", call.Protocol)
	}
	for name, protocol := range map[string]string{call.ASR: "openai-asr", call.Chat: "openai-chat", call.TTS: "openai-tts"} {
		e := cfg.Providers.Endpoints[name]
		u, err := url.Parse(e.BaseURL)
		if err != nil || u.Hostname() != "127.0.0.1" || e.Protocol != protocol || e.APIKeyEnv != "" {
			t.Errorf("expected local %s endpoint for %q", protocol, name)
		}
	}
}

func TestStartupRejectsTimeoutHierarchyBeforeServiceIO(t *testing.T) {
	profile := `listen: "127.0.0.1:8080"
providers:
  endpoints:
    broken:
      protocol: openai-chat
      model: fixture
      base_url: http://127.0.0.1:1
      timeout: 2s
      connect_timeout: 700ms
      first_token_timeout: 600ms
      max_concurrency: 1
`
	path := filepath.Join(t.TempDir(), "invalid.yaml")
	if err := os.WriteFile(path, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := Run(context.Background(), []string{"--config", path}, slog.Default(), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "connect_timeout") {
		t.Fatal(err)
	}
	t.Logf("configuration rejected in %s", time.Since(start))
}

func TestRoleChecksRequiredCredentialsAndPoolBeforeOpening(t *testing.T) {
	c := Config{RuntimeURL: "http://127.0.0.1:9000", Storage: StorageConfig{Driver: "memory"}, Providers: providers.Config{
		Routes:    map[providers.Role][]string{providers.DotChat: {"model"}},
		Endpoints: map[string]providers.Endpoint{"model": {APIKeyEnv: "MODEL_SECRET"}},
	}}
	env := map[string]string{"MODEL_SECRET": "  ", "LAMP_CALL_SIGNING_KEY": strings.Repeat("x", 32)}
	getenv := func(k string) string { return env[k] }
	if err := c.ValidateStart(Roles{Gateway: true}, getenv); err != nil {
		t.Fatal(err)
	}
	if err := c.ValidateStart(Roles{Gateway: true, Harness: true}, getenv); err == nil {
		t.Fatal("empty model credential accepted")
	}
	env["MODEL_SECRET"] = "present"
	if err := c.ValidateStart(Roles{Gateway: true, Harness: true}, getenv); err != nil {
		t.Fatal(err)
	}
	c.Storage.Driver = "postgres"
	env["LAMP_POSTGRES_DSN"] = "postgres://localhost:1/unreachable"
	env["LAMP_PGPOOL_MAX_CONNS"] = "2"
	env["LAMP_PGPOOL_MIN_CONNS"] = "3"
	if err := c.ValidateStart(Roles{Harness: true}, getenv); err == nil || !strings.Contains(err.Error(), "PGPOOL_MIN_CONNS") {
		t.Fatal(err)
	}
}

func TestPostgresStartupStorageByRole(t *testing.T) {
	cfg := Config{Storage: StorageConfig{Driver: "postgres"}, RuntimeURL: "http://127.0.0.1:8081"}
	env := map[string]string{
		"LAMP_POSTGRES_DSN":     "postgres://127.0.0.1:1/lamp",
		"LAMP_CALL_SIGNING_KEY": strings.Repeat("x", 32),
	}
	getenv := func(k string) string { return env[k] }
	check := func(selection, want string) {
		t.Helper()
		roles, err := ParseRoles(selection)
		if err != nil {
			t.Fatal(err)
		}
		err = cfg.ValidateStart(roles, getenv)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Fatalf("roles %s: got %v, want %q", selection, err, want)
		}
	}
	check("all", "object_storage or media_dir")
	cfg.MediaDir = "var/media"
	check("all", "")
	check("gateway", "LAMP_VALKEY_URL")
	for _, role := range []string{"harness", "realtime", "gateway,harness"} {
		check(role, "requires object_storage for durable artifacts")
	}
	env["LAMP_REDIS_URL"] = "redis://127.0.0.1:6379"
	check("all", "")
	env["LAMP_VALKEY_URL"] = "bad"
	check("all", "LAMP_VALKEY_URL")
	delete(env, "LAMP_VALKEY_URL")
	env["LAMP_ERASURE_ENABLED"] = "true"
	check("all", "erasure requires object_storage and Valkey")

	cfg.MediaDir = ""
	cfg.Objects = ObjectConfig{Endpoint: "http://127.0.0.1:9000", Bucket: "lamp", Region: "us-east-1", AccessKeyEnv: "KEY", SecretKeyEnv: "SECRET"}
	env["KEY"], env["SECRET"] = "fixture", "fixture"
	check("all", "")
	delete(env, "LAMP_REDIS_URL")
	check("all", "LAMP_VALKEY_URL")
	delete(env, "LAMP_ERASURE_ENABLED")
	check("all", "")
	for _, role := range []string{"harness", "realtime", "gateway,harness"} {
		check(role, "LAMP_VALKEY_URL")
		env["LAMP_REDIS_URL"] = "redis://127.0.0.1:6379"
		check(role, "")
		delete(env, "LAMP_REDIS_URL")
	}
}

func TestCombinedPostgresSharedFeaturesRequireCache(t *testing.T) {
	setDoctorWorkloadKeys(t, "gateway")
	env := map[string]string{
		"LAMP_POSTGRES_DSN":      "postgres://127.0.0.1:1/lamp",
		"LAMP_CALL_SIGNING_KEY":  strings.Repeat("x", 32),
		"LAMP_DRILL_PUBLIC_JWKS": os.Getenv("LAMP_IDENTITY_JWKS"),
		"KEY":                    "fixture",
		"SECRET":                 "fixture",
	}
	for name, cfg := range map[string]Config{
		"livekit":  {LiveKit: LiveKitConfig{URL: "wss://localhost", KeyEnv: "KEY", SecretEnv: "SECRET"}},
		"chaos":    {Resilience: ResilienceConfig{ChaosEnabled: true}},
		"channels": {Channels: []channels.Config{{ID: "chat", Provider: "telegram", AppID: "app", AgentID: "dot-default", SecretEnv: "SECRET"}}},
		"edge":     {Edge: EdgeConfig{Enabled: true, AdvertiseURL: "https://edge.local"}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg.Storage.Driver = "postgres"
			cfg.MediaDir = "var/media"
			roles := Roles{Gateway: true, Harness: true, Realtime: true}
			if err := cfg.ValidateStart(roles, func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), "LAMP_VALKEY_URL") {
				t.Fatalf("expected cache requirement, got %v", err)
			}
		})
	}
}

func TestDoctorAndServerRejectSameInvalidConfiguration(t *testing.T) {
	cfg := filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml")
	for _, tc := range []struct{ k, v, reason string }{
		{"LAMP_ERASURE_ENABLED", "true", "erasure requires PostgreSQL"},
		{"LAMP_ERASURE_ENABLED", "bad", "must be true or false"},
		{"LAMP_CALL_SIGNING_KEY", "short", "at least 32 bytes"},
	} {
		t.Run(tc.k+"-"+tc.v, func(t *testing.T) {
			t.Setenv(tc.k, tc.v)
			args := []string{"--config", cfg}
			if err := Run(t.Context(), args, slog.Default(), io.Discard); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("server error = %v", err)
			}
			var report bytes.Buffer
			if code := runDoctor(t.Context(), args, os.Getenv, &report, io.Discard); code != 1 {
				t.Fatal("doctor status", code)
			}
			var result struct {
				Healthy bool
				Checks  []struct{ Name, Status string }
			}
			if err := json.Unmarshal(report.Bytes(), &result); err != nil || result.Healthy {
				t.Fatalf("doctor report %s", &report)
			}
			for _, check := range result.Checks {
				if check.Name == "config" && check.Status == "failed" {
					return
				}
			}
			t.Fatalf("missing failing config check in %s", &report)
		})
	}
}
