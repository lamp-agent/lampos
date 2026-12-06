package engine

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/providers"
)

// Each scheduler can claim across all tenants. A private schema ensures the
// two replicas cannot claim another test's work, even on a shared test server.
func codePostgresPools(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	open := func(dsn string) *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open(dsn)
	schema := "lamp_code_test_" + strings.ReplaceAll(uuid(), "-", "")
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	a, b := open(dsn), open(dsn)
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	for _, name := range paths {
		migration, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(t.Context(), a, migration); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}

func TestPostgresCodeModeResumesAfterThirdReceiptAndExpiredWorker(t *testing.T) {
	poolA, poolB := codePostgresPools(t)
	a, b := store.NewPostgres(poolA), store.NewPostgres(poolB)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ExternalMutation}}
	calls := []providers.ToolCall{codeCall("outer", fiveCalls)}
	first, s := newCodeTestHarness(t, a, &crashCodeStore{RunStore: a, crashAt: 3}, reg, nil, calls)
	if _, err := first.SubmitRun(ctx, s.Owner, s.ID, "five", TurnInput{Text: "collect"}); err != nil {
		t.Fatal(err)
	}
	const leaseTTL = 5 * time.Minute
	claim, err := a.ClaimRun(ctx, "pg-first", leaseTTL)
	if err != nil || claim == nil {
		t.Fatal("first claim", err)
	}
	old, err := untilCodeStops(t, first, *claim)
	if !errors.Is(err, errCheckpointIO) || !slices.Equal(reg.executed, []int{1, 2, 3}) {
		t.Fatalf("after committing third receipt: %v, executions=%v", err, reg.executed)
	}
	// Shut down the original client pool without releasing its claim. Only
	// the database can tell a new VM which of the external effects finished.
	if err := poolA.Close(); err != nil {
		t.Fatal(err)
	}
	second, _ := newCodeTestHarness(t, b, &crashCodeStore{RunStore: b}, reg, nil, calls)
	if pending, err := b.ClaimRun(ctx, "pg-second", leaseTTL); err != nil || pending != nil {
		t.Fatalf("closed worker's unexpired lease: claim=%v err=%v", pending, err)
	}
	// Advance only this run's expiry after its third receipt is durable.
	// PostgreSQL still performs the takeover and fences both worker epochs.
	res, err := poolB.ExecContext(ctx, `UPDATE agent_runs SET lease_expires_at=to_timestamp(0)
		WHERE id=$1 AND lease_epoch=$2 AND lease_owner=$3 AND status='RUNNING'
		AND lease_expires_at>clock_timestamp()`, old.ID, old.LeaseEpoch, old.LeaseOwner)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("expire original lease: rows=%d err=%v", n, err)
	}
	claim, err = b.ClaimRun(ctx, "pg-second", leaseTTL)
	if err != nil || claim == nil {
		t.Fatalf("claim expired lease: %v", err)
	}
	if claim.ID != old.ID || claim.LeaseEpoch != old.LeaseEpoch+1 || claim.LeaseOwner != "pg-second" || claim.CrashTakeoverCount != 1 {
		t.Fatalf("takeover id=%s owner=%s epoch=%d crashes=%d", claim.ID, claim.LeaseOwner, claim.LeaseEpoch, claim.CrashTakeoverCount)
	}
	if err := b.CheckInnerCallCount(ctx, *claim, 1, "outer", 3); err != nil {
		t.Fatalf("new worker could not read three committed receipts: %v", err)
	}
	if err := b.CheckInnerCallCount(ctx, old, 1, "outer", 3); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("superseded VM read saved receipts: %v", err)
	}
	done, err := untilCodeStops(t, second, *claim)
	if err != nil || done.Status != store.RunCompleted || !slices.Equal(reg.executed, []int{1, 2, 3, 4, 5}) {
		t.Fatalf("status=%s err=%v executions=%v", done.Status, err, reg.executed)
	}
}
