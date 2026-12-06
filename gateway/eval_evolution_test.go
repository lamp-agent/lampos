package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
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
	app := "fixture_" + strings.ReplaceAll(newUUID(), "-", "")
	q := u.Query()
	q.Set("application_name", app)
	u.RawQuery = q.Encode()
	victim, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal("could not open private test backend")
	}
	defer victim.Close()
	name := func() string { return "lamp_arena_" + strings.ReplaceAll(newUUID(), "-", "") }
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
	if err = reapArenaSchemas(ctx, db); err != nil {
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
	if err = reapArenaSchemas(ctx, db); err != nil {
		t.Fatal(err)
	}
	for n, want := range map[string]bool{manual: true, live: true, dead: false} {
		var exists bool
		if err = db.QueryRowContext(ctx, "SELECT to_regnamespace($1) IS NOT NULL", n).Scan(&exists); err != nil || exists != want {
			t.Fatalf("schema %s present=%t, want %t, err=%v", n, exists, want, err)
		}
	}
}

func TestArenaDatabaseIsolation(t *testing.T) {
	e := &EvalEnvironment{}
	if err := e.VerifyArenaIsolation(t.Context(), nil); err != nil {
		t.Fatalf("hermetic arena accessed PostgreSQL: %v", err)
	}
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("requires evaluation PostgreSQL")
	}
	open := func(dsn string) *sql.DB {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("could not open the test database")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	primary := open(dsn)
	e.db = open(dsn)
	if err := e.VerifyArenaIsolation(t.Context(), primary); err == nil {
		t.Fatal("independent pools into the same database accepted")
	}
	if other := os.Getenv("LAMP_TEST_ARENA_SEPARATE_DSN"); other != "" {
		e.db = open(other)
		e.db.SetMaxOpenConns(1)
		if err := e.VerifyArenaIsolation(t.Context(), primary); err != nil {
			t.Fatalf("isolated arena database rejected: %v", err)
		}
		if err := e.VerifyArenaIsolation(t.Context(), e.db); err == nil || e.arenaDBVerified {
			t.Fatal("a failed isolation probe retained an earlier authorization")
		}
	}
}

func TestPublicArenaBindsOnlyCreatorWithinOriginalAuthority(t *testing.T) {
	ctx := t.Context()
	env, err := OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	catalog := registry.NewMemory()
	creator := api.Scope{TenantID: "tenant", UserID: "owner"}
	s, err := catalog.Create(ctx, creator, registry.Definition{ID: "public-editor", Archetype: registry.Companion, Visibility: registry.Public}, registry.Version{SystemPrompt: "Review formatting.", SandboxPolicy: registry.NoSandbox})
	if err != nil {
		t.Fatal(err)
	}
	enabled := true
	bind := env.ArenaDrivers(catalog, skillbundle.NewMemory(), func(ctx context.Context, who api.Scope, id string) (evo.Policy, error) {
		if who != creator || id != s.Definition.ID {
			return evo.Policy{}, evo.ErrNotFound
		}
		return evo.Policy{Enabled: enabled}, ctx.Err()
	})
	target := eval.AgentTarget{AgentID: s.Definition.ID, AgentVersion: s.Version.Version + 1}
	candidate := s.Version
	candidate.Version = target.AgentVersion
	candidate.SystemPrompt += " Keep the original headings."
	raw, err := json.Marshal(candidate)
	if err != nil {
		t.Fatal(err)
	}
	peer := api.Scope{TenantID: creator.TenantID, UserID: "reader"}
	if _, err = catalog.Install(ctx, peer, target.AgentID, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, who := range []api.Scope{peer, {TenantID: "foreign", UserID: creator.UserID}} {
		if _, err = bind(ctx, who, target, raw); !errors.Is(err, evo.ErrNotFound) {
			t.Fatalf("unauthorized creator %v: %v", who, err)
		}
	}
	driver, err := bind(ctx, creator, target, raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*registry.Version){
		func(v *registry.Version) { v.SandboxPolicy = registry.PersonalComputer },
		func(v *registry.Version) { v.IFCPolicy = api.IFCAuditOnly },
		func(v *registry.Version) { v.BlockUnaligned = !v.BlockUnaligned },
		func(v *registry.Version) { v.AllowedEgressDomains = []string{"reports.example"} },
		func(v *registry.Version) { v.ToolPolicy.AllowedMCPServers = []string{"new-server"} },
		func(v *registry.Version) { v.HarnessDefaults.CodeModeEnabled = !v.HarnessDefaults.CodeModeEnabled },
		func(v *registry.Version) { v.HarnessDefaults.MaxSteps++ },
	} {
		copy := candidate
		edit(&copy)
		changed, _ := json.Marshal(copy)
		if _, err = bind(ctx, creator, target, changed); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatalf("ceiling changed: %v", err)
		}
	}
	enabled = false
	if _, err = driver.RunEpisode(ctx, eval.EpisodeRequest{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked creator continued: %v", err)
	}
}
