package agenteval

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestArenaReapsDeadGuardOnly(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_ARENA_SEPARATE_DSN")
	if dsn == "" {
		t.Skip("requires a separate scratch PostgreSQL test database")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("could not open separate test database")
	}
	defer db.Close()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("expected a PostgreSQL fixture URL")
	}
	app := "fixture_" + strings.ReplaceAll(contracts.NewID(), "-", "")
	q := u.Query()
	q.Set("application_name", app)
	u.RawQuery = q.Encode()
	victim, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal("could not open private test backend")
	}
	defer victim.Close()
	name := func() string { return "lamp_arena_" + strings.ReplaceAll(contracts.NewID(), "-", "") }
	manual, live, dead := name(), name(), name()
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA "+manual); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + manual)
	cleanLive, err := createArenaSchema(ctx, db, live)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanLive(context.Background())
	cleanDead, err := createArenaSchema(ctx, victim, dead)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanDead(context.Background())
	var holdsSnapshot bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity
		WHERE datname=current_database() AND application_name=$1 AND backend_xmin IS NOT NULL)`, app).Scan(&holdsSnapshot); err != nil || holdsSnapshot {
		t.Fatalf("arena guard holds an old snapshot that blocks concurrent index creation: %v", err)
	}
	// A trial may still be using its namespace even after the guard backend
	// was disconnected. Keep that backend open until the first sweep.
	trial, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer trial.Close()
	if _, err = trial.ExecContext(ctx, "SELECT set_config('application_name',$1,false)", dead); err != nil {
		t.Fatal(err)
	}
	// Terminate only the uniquely named connection we own in this temporary
	// database. PostgreSQL must release its transaction lease on disconnect.
	var killed bool
	if err = db.QueryRowContext(ctx, "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1", app).Scan(&killed); err != nil || !killed {
		t.Fatal("test guard did not terminate", err)
	}
	assertPreserved := func() {
		t.Helper()
		var exists bool
		if err := db.QueryRowContext(ctx, "SELECT to_regnamespace($1) IS NOT NULL", dead).Scan(&exists); err != nil || !exists {
			t.Fatalf("premature removal of trial schema %s: %v", dead, err)
		}
	}
	if err = ReapArenaSchemas(ctx, db); err != nil {
		t.Fatal(err)
	}
	assertPreserved()
	if _, err = trial.ExecContext(ctx, "RESET application_name"); err != nil {
		t.Fatal(err)
	}
	// A stale sweep cannot drop a newer namespace that reused a name.
	if err = dropOrphanArenaSchema(ctx, db, dead, 0); err != nil {
		t.Fatal(err)
	}
	assertPreserved()
	if err = ReapArenaSchemas(ctx, db); err != nil {
		t.Fatal(err)
	}
	for n, want := range map[string]bool{manual: true, live: true, dead: false} {
		var exists bool
		if err = db.QueryRowContext(ctx, "SELECT to_regnamespace($1) IS NOT NULL", n).Scan(&exists); err != nil || exists != want {
			t.Fatalf("schema %s present=%t, want %t, err=%v", n, exists, want, err)
		}
	}
}
