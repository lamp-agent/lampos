package lifecycle

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lib/pq"
)

func TestSchemaCompatibilityWindow(t *testing.T) {
	for _, tc := range []struct {
		binary, observed, minimum int
		complete, want            bool
	}{
		{41, 41, 41, true, true},
		{42, 41, 41, true, false},
		{41, 42, 41, true, true},
		{42, 42, 41, true, true},
		{41, 42, 42, true, false},
		{42, 42, 42, true, true},
		{42, 43, 42, true, true},
		{42, 43, 43, true, false},
		{42, 42, 41, false, false},
		{41, 42, 41, false, false},
	} {
		if got := schemaCompatible(tc.binary, tc.observed, tc.minimum, tc.complete); got != tc.want {
			t.Errorf("binary %d on schema %d with minimum %d and complete=%t: got %t",
				tc.binary, tc.observed, tc.minimum, tc.complete, got)
		}
	}
}

func TestPostgresSchemaCompatibility(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	// Apply the real migrations in a private schema even on a populated test
	// database. Scope every connection, including the migration runner's.
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		if err != nil {
			t.Fatal("invalid test PostgreSQL URL")
		}
	}
	schema := "lamp_compat_" + strings.ToLower(rand.Text())
	db, err := sql.Open("postgres", dsn+" search_path="+schema+",public")
	if err != nil {
		t.Fatal("invalid test PostgreSQL configuration")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	run := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE SCHEMA " + schema)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := db.ExecContext(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	var current string
	if err := db.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current); err != nil || current != schema {
		t.Fatalf("incorrect schema before migration: %q, %v", current, err)
	}
	var vector bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
		WHERE e.extname='vector' AND n.nspname='public')`).Scan(&vector); err != nil || !vector {
		t.Fatalf("test PostgreSQL requires vector in public: %v", err)
	}
	check := func(previous, current error) {
		t.Helper()
		if err := CheckSchemaVersion(ctx, db, "postgres", 41); !errors.Is(err, previous) {
			t.Errorf("v41 startup: got %v, want %v", err, previous)
		}
		if err := CheckSchema(ctx, db, "postgres"); !errors.Is(err, current) {
			t.Errorf("current startup: got %v, want %v", err, current)
		}
	}
	files, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(files) != PostgreSQLVersion {
		t.Fatalf("expected %d migrations, got %d: %v", PostgreSQLVersion, len(files), err)
	}
	for i, file := range files {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(ctx, db, body); err != nil {
			t.Fatalf("applying %s: %v", filepath.Base(file), err)
		}
		if i+1 == 41 {
			check(nil, ErrSchemaMismatch)
		}
	}
	check(nil, nil)
	run("UPDATE lamp_schema_version SET min_binary_version=42")
	check(ErrSchemaMismatch, nil)
	run("UPDATE lamp_schema_version SET version=43")
	check(ErrSchemaMismatch, nil)
	run("ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version DROP NOT NULL")
	run("UPDATE lamp_schema_version SET version=42, min_binary_version=NULL")
	check(ErrSchemaMismatch, nil)
	run("UPDATE lamp_schema_version SET min_binary_version=41")
	run("ALTER TABLE session_write_fences DROP COLUMN fence_epoch")
	check(nil, ErrSchemaMismatch)
	run("ALTER TABLE agent_eval_jobs DROP COLUMN lease_epoch")
	check(ErrSchemaMismatch, ErrSchemaMismatch)
}
