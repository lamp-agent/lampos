package pgpool

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestPoolSettings(t *testing.T) {
	const dsn = "postgres://localhost/lamp"
	env := make(map[string]string)
	getenv := func(k string) string { return env[k] }
	c, err := config(dsn, 32, getenv)
	if err != nil || c.MaxConns != 32 || c.MinConns != 2 || c.MaxConnLifetime != 30*time.Minute || c.MaxConnLifetimeJitter != 5*time.Minute || c.ConnConfig.DefaultQueryExecMode != pgx.QueryExecModeCacheDescribe {
		t.Fatalf("unexpected default settings: %v", err)
	}
	if DirectDSN(dsn, getenv) != dsn {
		t.Fatal("a direct deployment must keep the configured DSN")
	}
	env = map[string]string{
		"LAMP_PGPOOL_MAX_CONNS":                "9",
		"LAMP_PGPOOL_MIN_CONNS":                "1",
		"LAMP_PGPOOL_MAX_CONN_LIFETIME":        "4m",
		"LAMP_PGPOOL_MAX_CONN_LIFETIME_JITTER": "10s",
		"LAMP_PGPOOL_QUERY_EXEC_MODE":          "simple_protocol",
		"LAMP_POSTGRES_DIRECT_DSN":             "direct",
	}
	c, err = config(dsn, 32, getenv)
	if err != nil || c.MaxConns != 9 || c.MinConns != 1 || c.MaxConnLifetime != 4*time.Minute || c.MaxConnLifetimeJitter != 10*time.Second || c.ConnConfig.DefaultQueryExecMode != pgx.QueryExecModeSimpleProtocol || DirectDSN(dsn, getenv) != "direct" {
		t.Fatalf("unexpected configured settings: %v", err)
	}
	for k, v := range map[string]string{
		"LAMP_PGPOOL_MAX_CONNS": "0", "LAMP_PGPOOL_MIN_CONNS": "33",
		"LAMP_PGPOOL_MAX_CONN_LIFETIME": "-2m", "LAMP_PGPOOL_MAX_CONN_LIFETIME_JITTER": "bad",
		"LAMP_PGPOOL_QUERY_EXEC_MODE": "cache_statement",
	} {
		env = map[string]string{k: v}
		if _, err := config(dsn, 32, getenv); err == nil {
			t.Errorf("%s accepted invalid value", k)
		}
	}
	if _, err := config("postgres://test-secret@localhost:badport/lamp", 32, getenv); err == nil || strings.Contains(err.Error(), "test-secret") {
		t.Fatal("invalid DSN must be rejected without echoing its contents")
	}
}

func TestOwnedPoolClose(t *testing.T) {
	db, err := Open(t.Context(), "postgres://localhost/lamp", 1, func(k string) string {
		if k == "LAMP_PGPOOL_MIN_CONNS" {
			return "0"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if db.Stats().MaxOpenConnections != 1 {
		t.Fatal("SQL facade ignored the configured bound")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresPoolTransactions(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	for _, mode := range []string{"cache_describe", "simple_protocol"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			db, err := Open(ctx, dsn, 1, func(k string) string {
				if k == "LAMP_PGPOOL_QUERY_EXEC_MODE" {
					return mode
				}
				return ""
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var got []byte
			var value string
			raw := []byte{0x1, 0x0, 0xfe}
			err = tx.QueryRowContext(ctx, `SELECT $1::bytea, $2::jsonb->>'title'`, raw, `{"title":"lamp's test"}`).Scan(&got, &value)
			if err != nil || !bytes.Equal(raw, got) || value != "lamp's test" {
				t.Fatalf("round trip: %v", err)
			}
			var prepared int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'stmtcache_%'").Scan(&prepared); err != nil || prepared != 0 {
				t.Fatalf("server-side statement cache: %d, %v", prepared, err)
			}
			_, err = tx.ExecContext(ctx, `SELECT 1/0`)
			var state interface{ SQLState() string }
			if !errors.As(err, &state) || state.SQLState() != "22012" {
				t.Fatal("missing SQLSTATE")
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := db.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// This opt-in fixture needs a dedicated PgBouncer transaction pool with one
// server slot. Both SQL clients stay open while ownership changes at COMMIT.
func TestPgBouncerTransactionHandoff(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_PGBOUNCER_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_PGBOUNCER_DSN to an isolated one-slot transaction pool")
	}
	for _, mode := range []string{"cache_describe", "simple_protocol"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			getenv := func(key string) string {
				if key == "LAMP_PGPOOL_QUERY_EXEC_MODE" {
					return mode
				}
				return ""
			}
			left, err := Open(ctx, dsn, 1, getenv)
			if err != nil {
				t.Fatal(err)
			}
			defer left.Close()
			right, err := Open(ctx, dsn, 1, getenv)
			if err != nil {
				t.Fatal(err)
			}
			defer right.Close()
			var backend int
			for i := 0; i < 8; i++ {
				db := left
				if i%2 != 0 {
					db = right
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				var pid, value int
				err = tx.QueryRowContext(ctx, `SELECT pg_backend_pid(),$1::integer+1`, i).Scan(&pid, &value)
				if err != nil || value != i+1 || (i != 0 && pid != backend) {
					_ = tx.Rollback()
					t.Fatalf("transaction %d did not reuse the sole backend: %v", i, err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				backend = pid
			}
		})
	}
}
