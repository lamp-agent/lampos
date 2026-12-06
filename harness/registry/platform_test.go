package registry

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func exercisePlatformRelease(t *testing.T, store Store, db *sql.DB, owner, peer api.Scope, key string) {
	t.Helper()
	ctx := t.Context()
	id := "sys.release-" + key
	schema := []byte(`{"type":"object","properties":{"task":{"type":"string"}},"additionalProperties":false}`)
	first := Seed{Definition: Definition{ID: id, Visibility: PublicPlatform, Archetype: TaskSpecialist},
		Version: Version{Version: 1, SystemPrompt: "first", MountedSkills: []MountedSkill{{SkillName: "release-skill", BundleDigest: "sha256:" + strings.Repeat("a", 64)}}, ToolPolicy: ToolPolicy{AllowedTools: []string{"read_artifact", "web_fetch"}},
			DelegationContract: &api.DelegationContract{InputSchema: schema, OutputSchema: schema}}}
	seed := func(s Seed) {
		t.Helper()
		if err := store.Seed(ctx, []Seed{s}); err != nil {
			t.Fatal("seed platform specialist", err)
		}
	}
	seed(first)
	seed(first)
	if _, err := store.Create(ctx, owner, Definition{ID: id}, first.Version); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("tenant create", err)
	}
	if _, err := store.Publish(ctx, owner, id, first.Version); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("tenant publish", err)
	}
	if _, err := store.EnsureInstalled(ctx, peer, id); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("direct install", err)
	}
	if _, err := store.Install(ctx, peer, id, InstallOptions{CustomPersonaOverride: "override"}); !errors.Is(err, ErrUnauthorizedForAgent) {
		t.Fatal("persona override", err)
	}
	get := func(ref string, n int) Snapshot {
		t.Helper()
		s, err := store.Resolve(ctx, peer, ref, n)
		if err != nil {
			t.Fatalf("resolve %s: %v", ref, err)
		}
		return s
	}
	s := get(id+"@stable", 1)
	if s.Definition.Visibility != PublicPlatform || s.Definition.OwnerUserID != System || s.Version.DelegationContract == nil || s.Version.DelegationContract.MaxSummaryTokens != 800 {
		t.Fatal("missing contract or system ownership", s)
	}
	if string(s.Version.DelegationContract.InputSchema) != `{"additionalProperties":false,"properties":{"task":{"type":"string"}},"type":"object"}` {
		t.Fatal("backend-dependent contract encoding", string(s.Version.DelegationContract.InputSchema))
	}
	s.Version.DelegationContract.InputSchema[0] = 'x'
	if next := get(id+"@v1", 1); next.Version.DelegationContract.InputSchema[0] != '{' {
		t.Fatal("mutable registry schema")
	}
	defs, err := store.List(ctx, peer)
	if err != nil || !slices.ContainsFunc(defs, func(d Definition) bool { return d.ID == id && d.OwnerUserID == System }) {
		t.Fatal("missing platform listing", err)
	}
	second := first
	second.Version = cloneVersion(first.Version)
	second.Version.Version = 2
	second.Version.SystemPrompt = "second"
	second.Version.ToolPolicy.AllowedTools = []string{"read_artifact"}
	seed(second)
	seed(second)
	seed(first)
	wrongArchive := first
	wrongArchive.Version = cloneVersion(first.Version)
	wrongArchive.Version.MountedSkills[0].BundleDigest = "sha256:" + strings.Repeat("b", 64)
	if err := store.Seed(ctx, []Seed{wrongArchive}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed historical release", err)
	}
	stable, pinned := get(id, 2), get(id+"@v1", 1)
	if stable.Version.SystemPrompt != "second" || pinned.Version.SystemPrompt != "first" || !slices.Equal(pinned.Version.ToolPolicy.AllowedTools, []string{"read_artifact"}) {
		t.Fatal("wrong effective pin", stable.Version.SystemPrompt, pinned.Version.SystemPrompt, pinned.Version.ToolPolicy)
	}
	if _, err := store.Resolve(ctx, owner, id+"@v1", 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("ignored optimistic check", err)
	}
	if _, err := store.Get(ctx, owner, id+"@v3", 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown future pin", err)
	}
	if _, err := store.Create(ctx, owner, Definition{ID: "parent-" + key}, Version{SystemPrompt: "delegate", HandoffAgentIDs: []string{id + "@v1", id + "@stable", id}}); err != nil {
		t.Fatal("business delegation without installation", err)
	}
	bad := second
	bad.Version.SystemPrompt = "replaced"
	if err := store.Seed(ctx, []Seed{bad}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("replaced published release", err)
	}
	if db != nil {
		// The evolution supersession trigger can archive a candidate without ever publishing it.
		q := "INSERT INTO agent_versions (" + versionColumns + ",lifecycle_state,parent_version) SELECT " + strings.Replace(versionColumns, "agent_id, version,", "agent_id, 3,", 1) + ",'ARCHIVED',2 FROM agent_versions WHERE agent_id=$1 AND version=2"
		if _, err := db.ExecContext(ctx, q, id); err != nil {
			t.Fatal("archived candidate fixture", err)
		}
		if _, err := store.Resolve(ctx, peer, id+"@v3", 0); !errors.Is(err, ErrNotFound) {
			t.Fatal("unpublished candidate exposed", err)
		}
		// Simulate the fenced evolution writer's publish/rollback transaction. A
		// restarting binary must preserve the evidence and never resurrect a rollback.
		transition := func(stmts ...string) {
			t.Helper()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			for _, q := range stmts {
				if _, err := tx.ExecContext(ctx, q, id); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		next := strings.ReplaceAll(strings.Replace(q, "agent_id, 3,", "agent_id, 4,", 1), "'ARCHIVED'", "'CANDIDATE'")
		transition(next, "UPDATE agent_versions SET lifecycle_state='ARCHIVED' WHERE agent_id=$1 AND version=2", `UPDATE agent_versions SET lifecycle_state='ACTIVE',specialist_badge='{"source":"promotion","version":4}' WHERE agent_id=$1 AND version=4`, "UPDATE agent_definitions SET latest_version=4 WHERE id=$1")
		fourth := second
		fourth.Version.Version = 4
		seed(first)
		seed(fourth)
		if b := get(id+"@stable", 4).Version.SpecialistBadge; b == nil || b.Source != "promotion" || b.Version != 4 {
			t.Fatal("promotion badge lost", b)
		}
		transition("UPDATE agent_versions SET lifecycle_state='ARCHIVED',rolled_back=TRUE WHERE agent_id=$1 AND version=4", "UPDATE agent_versions SET lifecycle_state='ACTIVE' WHERE agent_id=$1 AND version=2", "UPDATE agent_definitions SET latest_version=2 WHERE id=$1")
		seed(fourth)
		get(id+"@stable", 2)
		if _, err := store.Resolve(ctx, peer, id+"@v4", 0); !errors.Is(err, ErrNotFound) {
			t.Fatal("revoked release revived", err)
		}

	}
}
