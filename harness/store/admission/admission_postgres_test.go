package admission

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func postgresTestPool(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestPostgresAdmissionAcrossPoolsAndDisconnect(t *testing.T) {
	first := NewPostgresAdmission(postgresTestPool(t))
	second := NewPostgresAdmission(postgresTestPool(t))
	second.locks.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "pg-admission", UserID: contracts.NewID()}
	sid := contracts.NewID()
	err := first.WithSessionWrite(ctx, o, sid, func(held context.Context) error {
		wait, stop := context.WithTimeout(held, 180*time.Millisecond)
		defer stop()
		err := second.WithSessionWrite(wait, o, sid, func(context.Context) error {
			return errors.New("second writer entered a held session")
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting writer error = %v", err)
		}
		if err := second.WithSessionWrite(held, o, contracts.NewID(), func(context.Context) error { return nil }); err != nil {
			t.Fatal("unrelated lock blocked", err)
		}
		// Terminate only the backend holding this test's randomly scoped key.
		var terminated bool
		err = second.locks.QueryRowContext(held, `SELECT pg_terminate_backend(pid)
			FROM pg_locks WHERE locktype='advisory' AND granted AND objsubid=1
			AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
			AND ((classid::bigint << 32) | objid::bigint)=$1::bigint`, pgWriteKey(o, sid)).Scan(&terminated)
		if err != nil || !terminated {
			t.Fatal("terminate holder", terminated, err)
		}
		<-held.Done()
		return context.Cause(held)
	})
	if !errors.Is(err, contracts.ErrSessionWriteLost) {
		t.Fatal("expected ownership loss", err)
	}
	if err := second.WithSessionWrite(ctx, o, sid, func(context.Context) error { return nil }); err != nil {
		t.Fatal("lock leaked", err)
	}
}
