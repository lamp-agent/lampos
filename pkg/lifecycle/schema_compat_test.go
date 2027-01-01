package lifecycle

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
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
		{41, 43, 41, true, false},
		{41, 43, 42, true, false},
		{42, 43, 43, true, false},
		{44, 43, 42, true, false},
		{43, 44, 43, true, true},
		{44, 44, 43, true, true},
		{42, 44, 42, true, false},
		{43, 44, 44, true, false},
		{44, 44, 43, false, false},
		{44, 45, 44, true, true},
		{45, 45, 44, true, true},
		{45, 44, 43, true, false},
		{43, 45, 43, true, false},
		{44, 45, 45, true, false},
		{45, 45, 44, false, false},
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
	check := func(binary int, want error) {
		t.Helper()
		if err := CheckSchemaVersion(ctx, db, "postgres", binary); !errors.Is(err, want) {
			t.Errorf("v%d startup: got %v, want %v", binary, err, want)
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
		version := i + 1
		if version < 41 {
			continue
		}
		check(version, nil)
		if version >= 42 {
			var floor int
			if err := db.QueryRowContext(ctx, "SELECT min_binary_version FROM lamp_schema_version WHERE id=1").Scan(&floor); err != nil || floor != version-1 {
				t.Fatalf("schema %d: floor %d, want %d: %v", version, floor, version-1, err)
			}
			check(version-1, nil)
		}
		if version >= 43 {
			var def string
			if err := db.QueryRowContext(ctx, `SELECT column_default FROM information_schema.columns
				WHERE table_schema=current_schema() AND table_name='lamp_schema_version' AND column_name='min_binary_version'`).Scan(&def); err != nil || def != strconv.Itoa(version-1) {
				t.Fatalf("schema %d: default floor %q, want %d: %v", version, def, version-1, err)
			}
			check(version-2, ErrSchemaMismatch)
		}
		if version < PostgreSQLVersion {
			check(version+1, ErrSchemaMismatch)
		}
	}
	run("UPDATE lamp_schema_version SET min_binary_version=version")
	check(PostgreSQLVersion-1, ErrSchemaMismatch)
	check(PostgreSQLVersion, nil)
	run("UPDATE lamp_schema_version SET version=version+1")
	check(PostgreSQLVersion, nil)
	run("ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version DROP NOT NULL")
	run("UPDATE lamp_schema_version SET version=version-1, min_binary_version=NULL")
	check(PostgreSQLVersion-1, ErrSchemaMismatch)
	check(PostgreSQLVersion, nil)
	// Verify each binary really checks its own catalog requirements.
	run("UPDATE lamp_schema_version SET version=42, min_binary_version=41")
	run("ALTER TABLE session_write_fences DROP COLUMN fence_epoch")
	check(41, nil)
	check(42, ErrSchemaMismatch)
	run("ALTER TABLE agent_eval_jobs DROP COLUMN lease_epoch")
	check(41, ErrSchemaMismatch)
	check(42, ErrSchemaMismatch)
}
