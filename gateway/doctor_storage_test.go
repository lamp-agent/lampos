package gateway

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestDoctorSingleNodePostgresStorage(t *testing.T) {
	setDoctorWorkloadKeys(t, "gateway", "runtime", "realtime")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	cfg := fmt.Sprintf("listen: 127.0.0.1:8080\nstorage: {driver: postgres}\nmedia_dir: %q\n", dir)
	if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	// The local checks run independently of the unavailable database.
	env := map[string]string{
		"LAMP_POSTGRES_DSN":     "postgres://127.0.0.1:1/lamp",
		"LAMP_CALL_SIGNING_KEY": strings.Repeat("x", 32),
	}
	check := func(want string) {
		t.Helper()
		var report, stderr bytes.Buffer
		runDoctor(t.Context(), []string{"--config", path}, func(k string) string { return env[k] }, &report, &stderr)
		for _, probe := range []string{
			`"name":"valkey","mode":"in-process","status":"ok"`,
			`"name":"media","mode":"local-directory","status":"ok"`,
			`"name":"artifacts","mode":"local-directory","status":"` + want + `"`,
		} {
			if !strings.Contains(report.String(), probe) {
				t.Fatalf("missing %s in %s %s", probe, &report, &stderr)
			}
		}
	}
	check("ok")
	if err := os.WriteFile(filepath.Join(dir, "artifacts"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	check("failed")
}

// These checks use the real public command parser and the deployment's SQL,
// authenticated object storage and Valkey protocols on disposable fixtures.
func TestDoctorPersistentDependencies(t *testing.T) {
	config, err := os.ReadFile(filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			_, _ = w.Write([]byte(`{"data":[{"id":"fixture-model"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer remote.Close()
	t.Run("postgres", func(t *testing.T) {
		required := map[string]string{
			"LAMP_POSTGRES_DSN": os.Getenv("LAMP_TEST_POSTGRES_DSN"),
			"OBJ_KEY":           os.Getenv("LAMP_TEST_S3_ACCESS_KEY"), "OBJ_SECRET": os.Getenv("LAMP_TEST_S3_SECRET_KEY"),
		}
		redisAddr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
		dsn := required["LAMP_POSTGRES_DSN"]
		if dsn == "" || redisAddr == "" || required["OBJ_KEY"] == "" || os.Getenv("LAMP_TEST_S3_ENDPOINT") == "" {
			t.Skip("requires disposable database, Valkey and S3")
		}
		setDoctorWorkloadKeys(t, "gateway", "runtime", "realtime")
		required["LAMP_CALL_SIGNING_KEY"] = strings.Repeat("x", 32)
		required["LAMP_VALKEY_URL"] = "redis://" + redisAddr + "/0"
		cfg := strings.Replace(string(config), "driver: memory", "driver: postgres", 1)
		cfg = strings.Replace(cfg, "passwordless_local_fixture: true", "passwordless_local_fixture: false", 1)
		cfg = strings.Replace(cfg, "dev_mock_hands: true", "hands: {url: "+remote.URL+"}", 1)
		cfg = strings.Replace(cfg, "  endpoints:\n", "  endpoints:\n    test-model: {protocol: openai-chat, base_url: "+remote.URL+"/v1, model: fixture-model, timeout: 4s, max_concurrency: 1}\n", 1)
		cfg += fmt.Sprintf("\nobject_storage: {endpoint: %q, bucket: %q, region: %q, access_key_env: OBJ_KEY, secret_key_env: OBJ_SECRET}\n", os.Getenv("LAMP_TEST_S3_ENDPOINT"), os.Getenv("LAMP_TEST_S3_BUCKET"), os.Getenv("LAMP_TEST_S3_REGION"))
		path := filepath.Join(t.TempDir(), "test.yaml")
		if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		code := runDoctor(t.Context(), []string{"--config", path}, func(k string) string { return required[k] }, &out, &stderr)
		if code != 0 {
			t.Fatalf("doctor returned %d %s %s", code, &out, &stderr)
		}
		var report struct {
			Healthy bool
			Checks  []lifecycle.CheckResult
		}
		if err := json.Unmarshal(out.Bytes(), &report); err != nil || !report.Healthy {
			t.Fatal("unhealthy report")
		}
		for _, mode := range []string{"migration-pin", "ping", "signed-bucket-head", "http-readiness", "model-catalog"} {
			ok := false
			for _, c := range report.Checks {
				ok = ok || c.Mode == mode && c.Status == "ok"
			}
			if !ok {
				t.Fatalf("missing successful %s check", mode)
			}
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("open test database")
		}
		defer db.Close()
		for _, v := range []int{1, 600} {
			func() {
				tx, err := db.BeginTx(t.Context(), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err = tx.ExecContext(t.Context(), "UPDATE lamp_schema_version SET version=$1, min_binary_version=$1 WHERE id=1", v); err != nil {
					t.Fatal(err)
				}
				if !errors.Is(lifecycle.CheckSchema(t.Context(), tx, "postgres"), lifecycle.ErrSchemaMismatch) {
					t.Fatalf("accepted schema version %d", v)
				}
			}()
		}
	})
}
