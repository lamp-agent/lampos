package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	_ "github.com/lib/pq"
)

// Use private search paths for both connections. Never replace tables on the
// shared database, even when the suite is run concurrently by several workers.
func testDatabase(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for transactional plugin tests")
	}
	open := func(dsn string) *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("invalid test PostgreSQL settings")
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	admin := open(dsn)
	schema := "extensions_" + strings.ToLower(rand.Text())
	if _, err := admin.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("invalid PostgreSQL URL")
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema
	}
	a, b := open(dsn), open(dsn)
	for _, db := range []*sql.DB{a, b} {
		var got string
		if err := db.QueryRowContext(t.Context(), "SELECT current_schema()").Scan(&got); err != nil || got != schema {
			t.Fatal("incorrect search path", err)
		}
	}
	_, err := a.ExecContext(t.Context(), `CREATE TABLE agent_definitions(id varchar(64) COLLATE "C" PRIMARY KEY);
        CREATE TABLE tenant_apps(id text PRIMARY KEY);
        INSERT INTO agent_definitions VALUES('dot-default');
        INSERT INTO tenant_apps VALUES('demo')`)
	if err != nil {
		t.Fatal(err)
	}
	for _, direction := range []string{"up", "down", "up"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "deploy", "postgres", "migrations", "0019_extension_packages."+direction+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.ExecContext(t.Context(), string(raw)); err != nil {
			t.Fatalf("%s: %v", direction, err)
		}
	}
	return a, b
}

func TestPostgres(t *testing.T) {
	a, b := testDatabase(t)
	exerciseStore(t, NewPostgres(a), NewPostgres(b))
	ctx := t.Context()
	scope := extension.Scope{TenantID: "app.demo", AppID: "demo"}
	tx, err := a.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	got, err := ListTx(ctx, tx, scope)
	if err != nil || len(got) != 1 {
		t.Fatal("missing pinned package", err)
	}
	blocked, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if err := NewPostgres(b).Remove(blocked, scope, got[0].ID); err == nil || blocked.Err() == nil {
		t.Fatal("concurrent remove ignored transaction pin", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := NewPostgres(b).Remove(ctx, scope, got[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `DELETE FROM agent_definitions WHERE id='dot-default'`); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := b.QueryRowContext(ctx, `SELECT count(*) FROM extension_packages`).Scan(&count); err != nil || count != 0 {
		t.Fatal("orphan package", count, err)
	}
}

func TestPostgresHealth(t *testing.T) {
	a, b := testDatabase(t)
	ctx := t.Context()
	descriptor := plugin.Descriptor{ID: "summarize", Version: "1.0.0", Kind: plugin.SlotProvider, Health: "healthy",
		ConfigSchema: json.RawMessage(`{"type":"object","properties":{"key":{"type":"string","default":"secret-value"}}}`)}
	if err := Publish(ctx, a, "runtime", "a", []plugin.Descriptor{descriptor}); err != nil {
		t.Fatal(err)
	}
	failed := descriptor
	failed.Health = "unhealthy"
	if err := Publish(ctx, b, "runtime", "b", []plugin.Descriptor{failed}); err != nil {
		t.Fatal(err)
	}
	got, err := Live(ctx, b)
	if err != nil || len(got) != 1 || got[0].Health != "unhealthy" || strings.Contains(string(got[0].ConfigSchema), "secret-value") {
		t.Fatal("snapshot merge", err)
	}
	leaked := descriptor
	leaked.ConfigSchema = json.RawMessage(`{"const":"Bearer example-credential"}`)
	if err := Publish(ctx, b, "runtime", "a", []plugin.Descriptor{leaked}); !errors.Is(err, plugin.ErrInvalid) {
		t.Fatal("credential accepted", err)
	}
	if _, err := a.ExecContext(ctx, `UPDATE plugin_process_health SET expires_at=clock_timestamp()-interval '1 second' WHERE instance_id='b'`); err != nil {
		t.Fatal(err)
	}
	got, err = Live(ctx, b)
	if err != nil || len(got) != 1 || got[0].Health != "healthy" {
		t.Fatal("expired snapshot visible", err)
	}
	if err := Publish(ctx, a, "runtime", "a", nil); err != nil {
		t.Fatal(err)
	}
	got, err = Live(ctx, b)
	if err != nil || len(got) != 0 {
		t.Fatal("stale plugin visible", err)
	}
	var n int
	if err := a.QueryRowContext(ctx, `SELECT count(*) FROM plugin_process_health`).Scan(&n); err != nil || n != 1 {
		t.Fatal("missing expiry sweep", n, err)
	}
}

func TestPostgresRegistryReportLifecycle(t *testing.T) {
	a, b := testDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		Report(ctx, a, "lamp-realtime", func(context.Context) []plugin.Descriptor {
			return []plugin.Descriptor{{ID: "speech", Version: "1.0.0", Kind: plugin.SlotProvider, Health: "healthy", ConfigSchema: json.RawMessage(`{"type":"object"}`)}}
		}, nil)
	}()
	defer func() { cancel(); <-stopped }()
	for {
		ds, err := Live(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		if len(ds) == 1 && ds[0].ID == "speech" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	<-stopped
	ds, err := Live(t.Context(), b)
	if err != nil || len(ds) != 0 {
		t.Fatalf("stale registry after close: %v, %v", ds, err)
	}
}
