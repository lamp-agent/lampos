package scheduler

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

func TestErasureConfigurationRequiresExplicitDestinations(t *testing.T) {
	t.Setenv("LAMP_POSTGRES_DSN", "postgres://primary")
	if _, err := new(erasureWorker).bindViews(t.Context(), nil, "primary", "postgres://other"); err == nil {
		t.Fatal("accepted conflicting primary and BFF databases")
	}
	for _, tc := range []struct{ mode, dsn string }{{"", ""}, {"unknown", ""}, {"separate", ""}, {"none", "postgres://configured"}} {
		if _, err := new(erasureWorker).bindViews(t.Context(), nil, tc.mode, tc.dsn); err == nil {
			t.Errorf("accepted unbound BFF mode %q", tc.mode)
		}
	}
	for _, raw := range []string{"", "disabled,", "http://one,http://two", "a=http://one,a=http://two", "a=http://one,b=http://ONE/", "https://user:pass@host", "http://host/path", "https://host?secret", "file://host"} {
		if _, err := erasureOrigins(raw); err == nil {
			t.Errorf("accepted invalid origins %q", raw)
		}
	}
	if origins, err := erasureOrigins("disabled"); err != nil || len(origins) != 0 {
		t.Fatal(origins, err)
	}
	if origins, err := erasureOrigins("https://one/"); err != nil || origins[""] != "https://one" {
		t.Fatal(origins, err)
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "")
	if w, err := openErasure(t.Context(), nil, nil); err != nil || w != nil {
		t.Fatal(w, err)
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	if _, err := openErasure(t.Context(), new(sql.DB), nil); err == nil {
		t.Fatal("missing Valkey accepted")
	}
	t.Setenv("LAMP_ERASURE_COMPUTER_URLS", "disabled")
	t.Setenv("LAMP_S3_ENDPOINT", "")
	if _, err := openErasure(t.Context(), new(sql.DB), new(redis.Client)); err == nil || !strings.Contains(err.Error(), "S3") {
		t.Fatal("missing S3 accepted", err)
	}
}

func TestErasureUsesOnlyOwnerHomeAndSchedulerWorkload(t *testing.T) {
	signers, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	want, err := hands.HomeHost(owner, []string{"north", "south"})
	if err != nil {
		t.Fatal(err)
	}
	const operation = "53aa626b-2f49-4c93-8060-3785fd17db25"
	var hits atomic.Int32
	server := func(id string) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if id != want || r.Method != "POST" || r.URL.Path != "/v1/hands/computer/erase" {
				t.Error("unexpected erasure destination")
				w.WriteHeader(404)
				return
			}
			token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if _, err := signers[identity.Computerd].VerifyWorkload(token, identity.Scheduler); err != nil {
				w.WriteHeader(403)
				return
			}
			var q hands.ResetComputerRequest
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.OperationID != operation ||
				r.Header.Get("X-Lamp-Tenant") != base64.RawURLEncoding.EncodeToString([]byte(owner.TenantID)) ||
				r.Header.Get("X-Lamp-User") != base64.RawURLEncoding.EncodeToString([]byte(owner.UserID)) {
				t.Error("owner or idempotency key changed")
				w.WriteHeader(400)
				return
			}
			if hits.Add(1) == 1 {
				q.OperationID = "wrong-ack"
			}
			_ = json.NewEncoder(w).Encode(q)
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	origins, err := erasureOrigins("south=" + server("south") + ",north=" + server("north"))
	if err != nil {
		t.Fatal(err)
	}
	run := func(role string) error {
		return eraseComputers(t.Context(), nil, signers[role], http.DefaultClient, origins, owner, operation)
	}
	if err := run(identity.Runtime); err == nil {
		t.Fatal("runtime workload accepted")
	}
	if err := run(identity.Scheduler); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mismatched receipt accepted", err)
	}
	if err := run(identity.Scheduler); err != nil || hits.Load() != 2 {
		t.Fatal(hits.Load(), err)
	}
	redirect := httptest.NewServer(http.RedirectHandler(origins[want], 307))
	defer redirect.Close()
	origins[want] = redirect.URL
	if err := run(identity.Scheduler); err == nil || hits.Load() != 2 {
		t.Fatal("erasure followed a redirect", err)
	}
}

func TestErasureWorkerCancellationAndLogRedaction(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan struct{})
	var calls int
	var log bytes.Buffer
	w := &erasureWorker{processOne: func(ctx context.Context) (bool, error) {
		calls++
		switch calls {
		case 1:
			return true, errors.New("personal-data-in-error")
		case 2:
			return false, fmt.Errorf("personal-data-in-error: %w", compliance.ErrBindingMissing)
		case 3:
			return false, fmt.Errorf("personal-data-in-error: %w", compliance.ErrBindingMismatch)
		}
		close(entered)
		<-ctx.Done()
		return true, ctx.Err()
	}}
	go func() {
		defer close(done)
		w.run(ctx, time.Millisecond, 8, slog.New(slog.NewJSONHandler(&log, nil)))
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not retry")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker leaked after cancellation")
	}
	if calls != 4 || !strings.Contains(log.String(), "erasure_step") || !strings.Contains(log.String(), "erasure_binding_missing") ||
		!strings.Contains(log.String(), "erasure_binding_mismatch") || strings.Contains(log.String(), "personal-data-in-error") {
		t.Fatal(calls, log.String())
	}
}

func setErasureSigner(t *testing.T) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", "")
	t.Setenv("LAMP_IDENTITY_JWKS", fmt.Sprintf(`{"keys":[{"kty":"OKP","crv":"Ed25519","kid":"scheduler","iss":"spiffe://lamp/svc/scheduler","x":%q}]}`, b64(public)))
	t.Setenv("LAMP_SCHEDULER_SIGNING_KEY_FILE", "")
	t.Setenv("LAMP_SCHEDULER_KEY_ID", "scheduler")
	t.Setenv("LAMP_SCHEDULER_ED25519_SEED", b64(private.Seed()))
}

func TestErasureSchedulerClaimsDurableJob(t *testing.T) {
	db, caller, _ := fixture(t)
	auditDir := filepath.Join(t.TempDir(), "audit")
	t.Setenv("LAMP_AUDIT_DIR", auditDir)
	stopAudit, err := telemetry.StartAudit("lamp-scheduler")
	if err != nil {
		t.Fatal(err)
	}
	defer stopAudit()
	setErasureSigner(t)
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	t.Setenv("LAMP_ERASURE_COMPUTER_URLS", "disabled")
	t.Setenv("LAMP_APP_POSTGRES_DSN", "")
	var installed bool
	if err := db.QueryRowContext(t.Context(), `SELECT to_regnamespace('lamp_app') IS NOT NULL`).Scan(&installed); err != nil {
		t.Fatal(err)
	}
	if installed {
		t.Setenv("LAMP_ERASURE_BFF", "primary")
		if _, err := new(erasureWorker).bindViews(t.Context(), db, "none", ""); err == nil {
			t.Fatal("ignored existing BFF")
		}
	} else {
		t.Setenv("LAMP_ERASURE_BFF", "none")
		if _, err := new(erasureWorker).bindViews(t.Context(), db, "primary", ""); err == nil {
			t.Fatal("accepted missing BFF erasure contract")
		}
	}
	t.Setenv("LAMP_S3_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("LAMP_S3_REGION", "us-east-1")
	t.Setenv("LAMP_S3_BUCKET", "lamp-test")
	t.Setenv("LAMP_S3_ACCESS_KEY", "fixture")
	t.Setenv("LAMP_S3_SECRET_KEY", "fixture")
	t.Setenv("LAMP_S3_SESSION_TOKEN", "")
	cache := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer cache.Close()
	h, err := Open(t.Context(), db, cache, Settings{PollInterval: 20 * time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if h.erasure == nil {
		t.Fatal("enabled scheduler missing erasure lane")
	}
	job, err := compliance.Request(t.Context(), db, caller.Owner)
	if err != nil {
		t.Fatal(err)
	}
	if claimed, err := h.erasure.processOne(t.Context()); claimed || !errors.Is(err, compliance.ErrBindingMissing) {
		t.Fatal("scheduler advanced a job before runtime registration", claimed, err)
	}
	cfg := s3.Config{Endpoint: os.Getenv("LAMP_S3_ENDPOINT"), Region: "us-east-1", Bucket: "lamp-test"}
	binding, err := compliance.NewStorageBinding(cfg, cache.Options())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = binding.Register(t.Context(), db); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Bucket = "lamp-other"
	other, err := compliance.NewStorageBinding(cfg, cache.Options())
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Register(t.Context(), db); !errors.Is(err, compliance.ErrBindingMismatch) {
		t.Fatal("second runtime replaced the storage binding", err)
	}
	t.Setenv("LAMP_S3_BUCKET", cfg.Bucket)
	wrong, err := openErasure(t.Context(), db, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.close()
	if claimed, err := wrong.processOne(t.Context()); claimed || !errors.Is(err, compliance.ErrBindingMismatch) {
		t.Fatal("scheduler accepted a different bucket", claimed, err)
	}
	t.Setenv("LAMP_S3_BUCKET", "lamp-test")
	// The DSN below is only a LISTEN connection. All claims and writes go
	// through the schema-isolated fixture pool passed into Open.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Run(ctx, os.Getenv("LAMP_TEST_POSTGRES_DSN"))
	}()
	var got compliance.Status
	for {
		got, err = compliance.Lookup(ctx, db, caller.Owner)
		if err != nil || got.Phase != "SANDBOX" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler failed to drain erasure lane")
	}
	if err != nil || got.JobID != job.JobID || got.Phase != "OBJECTS" || got.Receipt != "" {
		t.Fatal(got, err)
	}
	if claimed, err := h.erasure.processOne(t.Context()); err != nil || claimed {
		t.Fatal("advanced before pending upload URLs expired", claimed, err)
	}
	// A replacement scheduler may first see a job on the final signing step.
	// It must check the same binding even when no object calls remain.
	var receiptJob string
	if err = db.QueryRowContext(t.Context(), `INSERT INTO erasure_jobs(owner_hash,step)
		VALUES(sha256(convert_to(gen_random_uuid()::text,'UTF8')),4) RETURNING id`).Scan(&receiptJob); err != nil {
		t.Fatal(err)
	}
	if claimed, err := wrong.processOne(t.Context()); claimed || !errors.Is(err, compliance.ErrBindingMismatch) {
		t.Fatal("misconfigured scheduler accepted a job awaiting a receipt", claimed, err)
	}
	var untouched bool
	if err = db.QueryRowContext(t.Context(), `SELECT step=4 AND epoch=0 AND receipt IS NULL FROM erasure_jobs WHERE id=$1`, receiptJob).Scan(&untouched); err != nil || !untouched {
		t.Fatal("misconfigured scheduler touched a pending receipt", err)
	}
	if claimed, err := h.erasure.processOne(t.Context()); err != nil || !claimed {
		t.Fatal("failed to commit receipt", claimed, err)
	}
	var committed bool
	if err := db.QueryRowContext(t.Context(), `SELECT step=5 AND receipt IS NOT NULL AND completed_at IS NOT NULL FROM erasure_jobs WHERE id=$1`, receiptJob).Scan(&committed); err != nil || !committed {
		t.Fatal("uncommitted receipt", err)
	}
	stopAudit()
	files, err := filepath.Glob(filepath.Join(auditDir, "*.jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing audit segment", err)
	}
	data, err := os.ReadFile(files[0])
	if err != nil || bytes.Count(data, []byte("erasure_completed")) != 1 || bytes.Contains(data, []byte(receiptJob)) || bytes.Contains(data, []byte(caller.Owner.UserID)) {
		t.Fatal("missing, duplicate or identifying completion audit", err)
	}
}
