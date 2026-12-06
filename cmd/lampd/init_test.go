package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/gateway"
)

func mockSecretEnv(k string) string {
	switch k {
	case "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY",
		"LAMP_USER_TOKEN", "LAMP_PERSONAL_BOOTSTRAP_TOKEN",
		"LAMP_S3_ACCESS_KEY", "LAMP_S3_SECRET_KEY":
		return "test-secret-value-for-quickstart-validation-32bytes"
	default:
		return ""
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

			// Verify config YAML parses cleanly via gateway's actual config loader!
			rawCfg, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatalf("read generated config: %v", err)
			}
			if _, err := gateway.Load(bytes.NewReader(rawCfg), mockSecretEnv); err != nil {
				t.Fatalf("generated config failed gateway.Load: %v", err)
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

func TestQuickstartAndOllamaConfigsParseCleanly(t *testing.T) {
	for _, rel := range []string{
		filepath.Join("..", "..", "deploy", "configs", "lamp.quickstart.yaml"),
		filepath.Join("..", "..", "deploy", "configs", "lamp.ollama.yaml"),
	} {
		raw, err := os.ReadFile(rel)
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		if _, err := gateway.Load(bytes.NewReader(raw), mockSecretEnv); err != nil {
			t.Fatalf("%s failed gateway.Load: %v", rel, err)
		}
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
