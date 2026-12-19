package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/gateway"
)

func singleNodeEnv(k string) string {
	switch k {
	case "LAMP_POSTGRES_DSN":
		return "postgres://lamp@postgres:5432/lamp?sslmode=disable"
	case "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY",
		"LAMP_USER_TOKEN", "LAMP_PERSONAL_BOOTSTRAP_TOKEN", "LAMP_CALL_SIGNING_KEY":
		return "test-secret-value-for-quickstart-validation-" + k
	default:
		return ""
	}
}

func mockSecretEnv(k string) string {
	switch k {
	case "LAMP_VALKEY_URL":
		return "redis://valkey:6379"
	case "LAMP_S3_ACCESS_KEY", "LAMP_S3_SECRET_KEY":
		return "test-secret-value-for-quickstart-validation-" + k
	default:
		return singleNodeEnv(k)
	}
}

func TestInitPresetsValidateThroughDoctorAndProtectOverwrite(t *testing.T) {
	for _, provider := range []string{"openai", "anthropic", "gemini", "ollama", "loopback"} {
		t.Run(provider, func(t *testing.T) {
			dir := t.TempDir()
			var stdout, stderr bytes.Buffer
			if code := runInit([]string{"--provider", provider, "--output-dir", dir}, &stdout, &stderr); code != 0 {
				t.Fatalf("init failed (%d): %s", code, stderr.String())
			}
			cfgPath := filepath.Join(dir, "lamp.local.yaml")
			envPath := filepath.Join(dir, ".env")
			durable := filepath.Join(dir, "lamp.compose.yaml")
			env, err := os.ReadFile(envPath)
			if err != nil || !strings.Contains(string(env), "LAMP_CONFIG_FILE="+filepath.ToSlash(durable)+"\n") {
				t.Fatal("generated env does not select the persistent profile")
			}
			if bytes.Contains(env, []byte("LAMP_MINIO_")) {
				t.Fatal("single-node init generated unused MinIO credentials")
			}
			readRing := func(name string) string {
				_, rest, ok := strings.Cut(string(env), name+"='")
				raw, _, end := strings.Cut(rest, "'\n")
				var ring struct {
					Active string
					Keys   map[string][]byte
				}
				if !ok || !end || json.Unmarshal([]byte(raw), &ring) != nil || len(ring.Keys[ring.Active]) != 32 {
					t.Fatalf("missing or invalid %s", name)
				}
				return string(ring.Keys[ring.Active])
			}
			if readRing("LAMP_ENVELOPE_KEYS") == readRing("LAMP_REASONING_KEYS") {
				t.Fatal("credential and private continuation keys must be independent")
			}
			checkComposeProfile(t, durable)
			jwksPath := filepath.Join(dir, "keys", "jwks.json")

			for _, p := range []string{cfgPath, envPath, jwksPath, filepath.Join(dir, "keys", "gateway.json")} {
				if _, err := os.Stat(p); err != nil {
					t.Fatalf("missing generated file %s: %v", p, err)
				}
			}

			var jwks struct {
				Keys []map[string]string `json:"keys"`
			}
			rawJWKS, err := os.ReadFile(jwksPath)
			if err != nil || json.Unmarshal(rawJWKS, &jwks) != nil || len(jwks.Keys) != 6 {
				t.Fatalf("invalid jwks: err=%v count=%d", err, len(jwks.Keys))
			}

			// Second run without --force must refuse to overwrite secrets.
			stderr.Reset()
			if code := runInit([]string{"--provider", provider, "--output-dir", dir}, &stdout, &stderr); code == 0 {
				t.Fatalf("expected overwrite protection without --force")
			}

			rawCfg, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatalf("read generated config: %v", err)
			}
			loaded, err := gateway.Load(bytes.NewReader(rawCfg), mockSecretEnv)
			if err != nil {
				t.Fatalf("generated config failed gateway.Load: %v", err)
			}
			if provider == "ollama" && loaded.Providers.Endpoints["chat"].FirstTokenTimeout != 45*time.Second {
				t.Fatal("local inference needs a bounded cold start budget")
			}

			// Loopback preset must pass full doctor check cleanly with zero external deps.
			if provider == "loopback" {
				if code := gateway.DevMain([]string{"doctor", "--config", cfgPath}, startDevHands, mountApp, nil); code != 0 {
					t.Fatalf("doctor rejected generated loopback config (exit %d)", code)
				}
			}
		})
	}
}

func checkComposeProfile(t *testing.T, path string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := gateway.Load(bytes.NewReader(raw), singleNodeEnv)
	if err != nil {
		t.Fatalf("load %s: %v", path, err)
	}
	if cfg.Storage.Driver != "postgres" || cfg.MediaDir != "/app/var/media" || cfg.Objects.Endpoint != "" ||
		cfg.DevHands || cfg.PasswordlessLocalFixture ||
		cfg.DevEphemeralIdentity || len(cfg.PasswordlessBootstrap) != 1 || cfg.Listen != "0.0.0.0:8080" {
		t.Fatalf("%s cannot start a persistent all-in-one container", path)
	}
	roles, err := gateway.ParseRoles("all")
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidateStart(roles, mockSecretEnv); err != nil {
		t.Fatalf("validate %s: %v", path, err)
	}
	if err := cfg.ValidateStart(roles, singleNodeEnv); err != nil {
		t.Fatalf("validate %s without Valkey or S3: %v", path, err)
	}
	for _, endpoint := range cfg.Providers.Endpoints {
		if endpoint.Protocol == "openai-chat" && endpoint.APIKeyEnv == "" && endpoint.FirstTokenTimeout != 45*time.Second {
			t.Fatalf("unexpected Ollama cold start budget in %s", path)
		}
	}
}

func TestQuickstartAndOllamaComposeProfiles(t *testing.T) {
	for _, rel := range []string{
		filepath.Join("..", "..", "deploy", "configs", "lamp.quickstart.yaml"),
		filepath.Join("..", "..", "deploy", "configs", "lamp.ollama.yaml"),
	} {
		checkComposeProfile(t, rel)
	}
}

func TestInitRejectsUnknownProvider(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := runInit([]string{"--provider", "unknown", "--output-dir", t.TempDir()}, &stdout, &stderr); code == 0 {
		t.Fatal("expected error for unknown provider")
	}
	if !strings.Contains(stderr.String(), "unsupported --provider") {
		t.Fatalf("unexpected error output: %s", stderr.String())
	}
}

func TestInitDefaultComposeBindPath(t *testing.T) {
	t.Chdir(t.TempDir())
	var stdout, stderr bytes.Buffer
	if code := runInit([]string{"--provider", "loopback"}, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed (%d): %s", code, stderr.String())
	}
	raw, err := os.ReadFile(".env")
	if err != nil || !strings.Contains(string(raw), "\nLAMP_CONFIG_FILE=./lamp.compose.yaml\n") {
		t.Fatal("default init must reference the persistent file with a relative bind path")
	}
}
