package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
)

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
