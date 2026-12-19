package store

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

type postgresFixture struct {
	*Postgres
	db *sql.DB
}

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

// A scheduler can claim jobs across tenants. Give these tests their own
// schema so they never consume tasks in another test's or deployment's queue.
func isolatedDispatchPools(t *testing.T) (*postgresFixture, *postgresFixture) {
	t.Helper()
	admin := postgresTestPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	schema := "lamp_dispatch_test_" + strings.ReplaceAll(newID(), "-", "")
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error("drop isolated dispatch schema", err)
		}
	})
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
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
	open := func() *postgresFixture {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return &postgresFixture{Postgres: NewPostgres(db), db: db}
	}
	a, b := open(), open()
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	for _, name := range paths {
		migration, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(ctx, a.db, migration); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}

func newID() string { return contracts.NewID() }

func validID(s string) bool { return contracts.ValidID(s) }

func tenantDigest(t string) []byte { return contracts.TenantDigest(t) }
