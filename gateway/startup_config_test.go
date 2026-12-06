package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/providers"
)

func TestStorageDriverRejectsMySQL(t *testing.T) {
	_, err := Load(strings.NewReader("storage: {driver: mysql}"), func(string) string { return "" })
	if err == nil || !strings.Contains(err.Error(), "unsupported storage.driver \"mysql\": use postgres or memory") {
		t.Fatalf("expected available storage drivers in validation error, got %v", err)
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
