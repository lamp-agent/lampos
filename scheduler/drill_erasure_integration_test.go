package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

func TestExpiredDrillErasureAcrossStores(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	endpoint := os.Getenv("LAMP_TEST_S3_ENDPOINT")
	if addr == "" || endpoint == "" {
		t.Skip("requires disposable PostgreSQL, Valkey and S3")
	}
	ctx := t.Context()
	db, _, _ := fixture(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	setErasureSigner(t)
	t.Setenv("LAMP_AUDIT_DIR", filepath.Join(t.TempDir(), "audit"))
	stopAudit, err := telemetry.StartAudit("lamp-scheduler")
	check(err)
	t.Cleanup(stopAudit)
	for _, k := range []string{"ENDPOINT", "REGION", "BUCKET", "ACCESS_KEY", "SECRET_KEY", "SESSION_TOKEN"} {
		t.Setenv("LAMP_S3_"+k, os.Getenv("LAMP_TEST_S3_"+k))
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	t.Setenv("LAMP_DRILL_RETENTION_TTL", "24h")
	t.Setenv("LAMP_ERASURE_COMPUTER_URLS", "disabled")
	t.Setenv("LAMP_APP_POSTGRES_DSN", "")
	var hasViews bool
	check(db.QueryRowContext(ctx, "SELECT to_regnamespace('lamp_app') IS NOT NULL").Scan(&hasViews))
	if hasViews {
		t.Setenv("LAMP_ERASURE_BFF", "primary")
	} else {
		t.Setenv("LAMP_ERASURE_BFF", "none")
	}
	cfg := s3.Config{Endpoint: endpoint, Region: os.Getenv("LAMP_S3_REGION"), Bucket: os.Getenv("LAMP_S3_BUCKET"), AccessKey: os.Getenv("LAMP_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_S3_SESSION_TOKEN")}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	cfg.HTTPClient = &http.Client{Transport: transport, Timeout: 15 * time.Second}
	objects, err := s3.New(cfg)
	check(err)
	cache := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = cache.Close() })
	binding, err := compliance.NewStorageBinding(cfg, cache.Options())
	check(err)
	check(binding.Register(ctx, db))
	worker, err := openErasure(ctx, db, cache)
	check(err)
	defer worker.close()

	marker := fmt.Sprintf("saga_%x", time.Now().UnixNano())
	target := api.Scope{TenantID: "drill_" + marker, UserID: "drill_actor"}
	other := api.Scope{TenantID: target.TenantID + "_sibling", UserID: target.UserID}
	live := api.Scope{TenantID: "customer_" + marker, UserID: "actor"}
	_, err = db.ExecContext(ctx, "INSERT INTO drill_compartments(drill_id,created_at) VALUES($1,clock_timestamp()-interval '2 days')", target.TenantID)
	check(err)
	type sentinel struct {
		owner                    api.Scope
		session, cacheKey, value string
		prefixes                 []string
	}
	var sentinels []sentinel
	for _, owner := range []api.Scope{target, other, live} {
		tx, err := db.BeginTx(ctx, nil)
		check(err)
		_, session, err := store.EnsurePostgresDotTx(ctx, tx, owner)
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		check(tx.Commit())
		s := sentinel{owner: owner, session: session.ID, cacheKey: ownerkeys.Window(owner, session.ID), value: owner.TenantID,
			prefixes: []string{ownerkeys.Artifacts(owner), ownerkeys.Media(owner), ownerkeys.Sandboxes(owner)}}
		sentinels = append(sentinels, s)
		check(cache.Set(ctx, s.cacheKey, s.value, time.Hour).Err())
		t.Cleanup(func() {
			c, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			if err := cache.Del(c, s.cacheKey, ownerkeys.ErasureFence(owner)).Err(); err != nil {
				t.Error(err)
			}
			for _, p := range s.prefixes {
				if err := objects.DeletePrefix(c, p); err != nil {
					t.Error(err)
				}
			}
		})
		for _, p := range s.prefixes {
			check(objects.Put(ctx, p+"marker", "text/plain", []byte(s.value)))
		}
	}
	run := func(want string) compliance.Status {
		t.Helper()
		did, err := worker.processOne(ctx)
		check(err)
		status, err := compliance.Lookup(ctx, db, target)
		check(err)
		if !did || status.Phase != want || (status.Receipt != "") != (want == "COMPLETED") {
			t.Fatalf("worker admitted=%t, phase=%s, want %s", did, status.Phase, want)
		}
		return status
	}
	job := run("OBJECTS")
	did, err := worker.processOne(ctx)
	check(err)
	if did {
		t.Fatal("object sweep ignored outstanding upload grants")
	}
	if os.Getenv("LAMP_TEST_REAL_ERASURE_DRAIN") == "true" {
		var remaining float64
		check(db.QueryRowContext(ctx, "SELECT extract(epoch FROM available_at-clock_timestamp()) FROM erasure_jobs WHERE id=$1", job.JobID).Scan(&remaining))
		t.Log("observing upload-grant drain before object erasure")
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Duration(remaining*float64(time.Second)) + 100*time.Millisecond):
		}
	} else {
		// Accelerate only the waiting period, after observing that the worker
		// honored it. Every plane and its signed receipt use the real coordinator.
		_, err = db.ExecContext(ctx, "UPDATE erasure_jobs SET available_at=clock_timestamp() WHERE id=$1 AND step=1", job.JobID)
		check(err)
	}
	run("CACHE")
	run("SQL")
	run("RECEIPT")
	done := run("COMPLETED")
	signer, err := identity.LoadAuthority(identity.Scheduler)
	check(err)
	receipt, err := signer.VerifyErasureReceipt(done.Receipt)
	check(err)
	if receipt.JobID != job.JobID {
		t.Fatal("signed receipt identifies a different job")
	}

	for _, s := range sentinels {
		gone := s.owner == target
		var present bool
		check(db.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM sessions WHERE id=$1)", s.session).Scan(&present))
		if present == gone {
			t.Errorf("wrong session retention for %s", s.owner.TenantID)
		}
		actual, err := cache.Get(ctx, s.cacheKey).Result()
		if gone && !errors.Is(err, redis.Nil) || !gone && (err != nil || actual != s.value) {
			t.Errorf("wrong cache retention for %s: %v", s.owner.TenantID, err)
		}
		for _, p := range s.prefixes {
			got, err := objects.Get(ctx, p+"marker", 512)
			if gone && !errors.Is(err, fs.ErrNotExist) || !gone && (err != nil || string(got) != s.value) {
				t.Errorf("wrong object retention for %s: %v", p, err)
			}
		}
	}
}
