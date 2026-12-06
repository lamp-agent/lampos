package gateway

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestLampdDoctorPublishedLoopback(t *testing.T) {
	cfg, err := os.ReadFile(filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	cfg = bytes.Replace(cfg, []byte("var/media"), []byte(filepath.ToSlash(filepath.Join(dir, "media"))), 1)
	if err = os.WriteFile(path, cfg, 0600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	if code := runDoctor(t.Context(), []string{"--config", path}, func(string) string { return "" }, &out, &stderr); code != 0 {
		t.Fatalf("code=%d stderr=%v report=%v", code, &stderr, &out)
	}
	var result struct {
		Healthy bool
		Checks  []lifecycle.CheckResult
	}
	if err = json.Unmarshal(out.Bytes(), &result); err != nil || !result.Healthy || len(result.Checks) < 7 {
		t.Fatal(result, err)
	}
	for _, r := range result.Checks {
		if r.Status != "ok" {
			t.Fatal(r)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "media")); !os.IsNotExist(err) {
		t.Fatal("doctor initialized the deployment")
	}
}

func setDoctorWorkloadKeys(t *testing.T, roles ...string) {
	t.Helper()
	var keys []map[string]string
	for _, role := range roles {
		pub, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		prefix := "LAMP_" + strings.ToUpper(role)
		t.Setenv(prefix+"_SIGNING_KEY_FILE", "")
		t.Setenv(prefix+"_KEY_ID", role)
		t.Setenv(prefix+"_ED25519_SEED", base64.RawURLEncoding.EncodeToString(private.Seed()))
		keys = append(keys, map[string]string{"kty": "OKP", "crv": "Ed25519", "kid": role, "x": base64.RawURLEncoding.EncodeToString(pub), "iss": "spiffe://lamp/svc/" + role})
	}
	jwks, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_IDENTITY_JWKS", string(jwks))
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", "")
}

func TestDoctorWorkloadIdentityMatchesHost(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	config := strings.Replace(string(raw), "passwordless_local_fixture: true", "passwordless_local_fixture: false", 1)
	config = strings.Replace(config, "dev_mock_hands: true", "dev_mock_hands: false", 1)
	path := filepath.Join(t.TempDir(), "config.yaml")
	save := func() {
		t.Helper()
		if err := os.WriteFile(path, []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
	}
	save()
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", "")
	t.Setenv("LAMP_GATEWAY_SIGNING_KEY_FILE", "")
	t.Setenv("LAMP_GATEWAY_ED25519_SEED", "")
	args := []string{"--config", path}
	if err := Run(t.Context(), args, slog.Default(), io.Discard); err == nil || !strings.Contains(err.Error(), "initialize workload identities") {
		t.Fatalf("host error %v", err)
	}
	var report bytes.Buffer
	if code := runDoctor(t.Context(), args, os.Getenv, &report, io.Discard); code != 1 || !strings.Contains(report.String(), `"name":"identity","mode":"workload-keys","status":"failed"`) {
		t.Fatalf("doctor = %d %s", code, &report)
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
		}
	}))
	defer remote.Close()
	config = strings.Replace(config, "edge: {enabled: true}", "edge: {enabled: false}", 1)
	config += "\nruntime_url: " + remote.URL + "\n"
	save()
	setDoctorWorkloadKeys(t, "gateway")
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("x", 32))
	t.Setenv("LAMP_RUNTIME_ED25519_SEED", "")
	t.Setenv("LAMP_REALTIME_ED25519_SEED", "")
	report.Reset()
	if code := runDoctor(t.Context(), append(args, "--roles", "gateway"), os.Getenv, &report, io.Discard); code != 0 || !strings.Contains(report.String(), `"name":"runtime"`) || strings.Contains(report.String(), `"name":"model.`) {
		t.Fatalf("split gateway = %d %s", code, &report)
	}
	t.Setenv("LAMP_DRILL_PUBLIC_JWKS", os.Getenv("LAMP_IDENTITY_JWKS"))
	config += "\nresilience: {chaos_enabled: true}\n"
	save()
	report.Reset()
	if code := runDoctor(t.Context(), append(args, "--roles", "gateway"), os.Getenv, &report, io.Discard); code != 1 || !strings.Contains(report.String(), `"name":"identity","mode":"workload-keys","status":"failed"`) {
		t.Fatalf("shared workload/drill key returned %d %s", code, &report)
	}
}

func TestDoctorChecksConfiguredDEFCONRegister(t *testing.T) {
	t.Setenv("LAMP_DEFCON_VALKEY_URL", "invalid-register")
	var report bytes.Buffer
	args := []string{"--config", filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml")}
	if code := runDoctor(t.Context(), args, os.Getenv, &report, io.Discard); code != 1 || !strings.Contains(report.String(), `"name":"defcon","mode":"shared-register","status":"failed"`) {
		t.Fatalf("unavailable DEFCON register returned %d %s", code, &report)
	}
	if strings.Contains(report.String(), "invalid-register") {
		t.Fatal("dependency report exposed the control-plane endpoint")
	}
}

func TestDoctorSandboxUsesReadiness(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" || r.Method != "GET" {
			t.Error("unexpected route")
		}
		http.Error(w, "internal-secret-fixture", 503)
	}))
	defer srv.Close()
	if err := checkReadiness(t.Context(), srv.URL); err == nil || strings.Contains(err.Error(), "fixture") {
		t.Fatal("unexpected readiness result", err)
	}
}
