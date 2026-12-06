package registry_test

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestSessionDistributionIsStable(t *testing.T) {
	selected := 0
	for i := 0; i < 10000; i++ {
		id := fmt.Sprintf("33623d68-c411-4c3c-8d09-%012x", i)
		n := registry.CanaryBucket("alice", id)
		if n != registry.CanaryBucket("alice", strings.ToUpper(id)) {
			t.Fatalf("noncanonical bucket for %s", id)
		}
		if n < 20 {
			selected++
		}
	}
	if selected < 1850 || selected > 2150 {
		t.Fatalf("20 percent bucket has %d / 10000 IDs", selected)
	}
}

// Covers the actual DB insertion trigger, the public session repository and
// the private registry read the runtime repeats before tool dispatch.
func TestSessionCanaryPinAndRollback(t *testing.T) {
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("set the dedicated database DSN")
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		repo := store.NewPostgres(db)
		cat := repo.AgentRegistry()
		var salt [8]byte
		if _, err = rand.Read(salt[:]); err != nil {
			t.Fatal(err)
		}
		owner := api.Scope{TenantID: fmt.Sprintf("pin-%x", salt), UserID: "Élodie"}
		id := fmt.Sprintf("reader-%x", salt)
		ctx := t.Context()
		_, _, err = repo.EnsureDot(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		_, err = cat.Create(ctx, owner, registry.Definition{ID: id}, registry.Version{SystemPrompt: "original",
			IFCPolicy: api.IFCCleanRoom, BlockUnaligned: true, AllowedEgressDomains: []string{"docs.example", "reports.example"}})
		if err != nil {
			t.Fatal(err)
		}
		early, err := repo.OpenAgentSession(ctx, owner, id, "already open")
		if err != nil {
			t.Fatal(err)
		}
		exec := func(q string, args ...any) {
			t.Helper()
			if _, err := db.ExecContext(ctx, q, args...); err != nil {
				t.Fatal(err)
			}
		}
		exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"AUTO_CANARY","canary_traffic_pct":20}' WHERE id=$1`, id)
		// The fixture writes an already-gated canary, using a real new
		// row. A campaign's independent admission checks have separate tests.
		exec(`INSERT INTO agent_versions (agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,parent_version,lifecycle_state,ifc_policy,allowed_egress_domains)
              SELECT agent_id,2,'candidate',model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,1,'CANARY','AUDIT_ONLY','["docs.example","other.example"]' FROM agent_versions WHERE agent_id=$1 AND version=1`, id)
		seen := map[int]string{}
		var slug [4]byte
		copy(slug[:], salt[:])
		for i := 0; len(seen) < 2 && i < 1000; i++ {
			sid := fmt.Sprintf("%x-c411-4c3c-8d09-%012x", slug, i)
			want := 1
			prompt := "original"
			if registry.CanaryBucket(owner.UserID, sid) < 20 {
				want, prompt = 2, "candidate"
			}
			if seen[want] != "" {
				continue
			}
			prediction, err := registry.RouteNewSession(ctx, cat, owner, id, sid)
			if err != nil || prediction.Version.Version != want || prediction.IsCanary != (want == 2) {
				t.Fatalf("prediction %d/%d %v", prediction.Version.Version, want, err)
			}
			room, err := repo.OpenAgentSession(ctx, owner, id, "routed", sid)
			if err != nil || room.AgentVersion != want {
				t.Fatalf("open %d/%d %v", room.AgentVersion, want, err)
			}
			got, err := registry.ResolveSession(ctx, cat, owner, id, sid, want)
			if err != nil || got.Version.SystemPrompt != prompt || got.Definition.LatestVersion != 1 || got.IsCanary != (want == 2) {
				t.Fatalf("selected policy %v, %v", got, err)
			}
			domains := []string{"docs.example", "reports.example"}
			if want == 2 {
				domains = domains[:1]
			}
			for _, v := range []registry.Version{prediction.Version, got.Version} {
				if v.IFCPolicy != api.IFCCleanRoom || !v.BlockUnaligned || !slices.Equal(v.AllowedEgressDomains, domains) {
					t.Fatalf("assignment widened the active IFC grant: %q, %t, %v", v.IFCPolicy, v.BlockUnaligned, v.AllowedEgressDomains)
				}
			}
			seen[want] = sid
		}
		if len(seen) != 2 {
			t.Fatal("both cohorts must be exercised")
		}
		mustResolve := func(owner api.Scope, sid string, want int, prompt string) {
			t.Helper()
			s, err := registry.ResolveSession(ctx, cat, owner, id, sid, want)
			if err != nil || s.Version.SystemPrompt != prompt {
				t.Fatalf("resolve @%d prompt %q, error %v", want, s.Version.SystemPrompt, err)
			}
		}
		mustResolve(owner, early.ID, 1, "original")
		foreign := api.Scope{TenantID: owner.TenantID, UserID: "other"}
		if _, err := registry.ResolveSession(ctx, cat, foreign, id, seen[2], 2); err == nil {
			t.Fatal("cross-owner session resolution")
		}
		if _, err := registry.ResolveSession(ctx, cat, owner, id, seen[1], 2); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("caller could select the other bucket: %v", err)
		}
		exec("UPDATE agent_versions SET lifecycle_state='ARCHIVED',rolled_back=TRUE WHERE agent_id=$1 AND version=2", id)
		mustResolve(owner, seen[2], 1, "original")
		future, err := registry.RouteNewSession(ctx, cat, owner, id, seen[2])
		if err != nil || future.Version.Version != 1 || future.IsCanary {
			t.Fatalf("rollback served %d, %v", future.Version.Version, err)
		}
		third, err := cat.Publish(ctx, owner, id, registry.Version{SystemPrompt: "operator revision"}, 1)
		if err != nil || third.Version != 3 {
			t.Fatalf("operator publication reused a candidate number: %+v %v", third, err)
		}
		mustResolve(owner, early.ID, 3, "operator revision")
		mustResolve(owner, seen[2], 3, "operator revision")
		// A vetted promotion keeps existing experiment sessions on their
		// assigned behavior; every new session gets the promoted ACTIVE.
		exec(`INSERT INTO agent_versions (agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,parent_version,lifecycle_state)
                SELECT agent_id,4,'promoted',model_role_overrides,harness_defaults,tool_policy,remote_tools,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,3,'CANDIDATE' FROM agent_versions WHERE agent_id=$1 AND version=3`, id)
		exec("UPDATE agent_versions SET lifecycle_state='ARCHIVED' WHERE agent_id=$1 AND version=3", id)
		exec("UPDATE agent_versions SET lifecycle_state='ACTIVE' WHERE agent_id=$1 AND version=4", id)
		exec("UPDATE agent_definitions SET latest_version=4 WHERE id=$1", id)
		mustResolve(owner, early.ID, 3, "operator revision")
		fresh, err := repo.OpenAgentSession(ctx, owner, id, "after promotion")
		if err != nil || fresh.AgentVersion != 4 {
			t.Fatalf("new session at v%d, %v", fresh.AgentVersion, err)
		}
		mustResolve(owner, fresh.ID, 4, "promoted")
		snap, err := registry.ResolveSession(ctx, cat, owner, id, early.ID, 0)
		if err != nil || snap.Version.CreatedAt.IsZero() || snap.Definition.LatestVersion != 4 {
			t.Fatalf("lost pin timestamp or authorization revision: %+v %v", snap, err)
		}
		exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":false,"mode":"DISABLED"}' WHERE id=$1`, id)
		mustResolve(owner, early.ID, 4, "promoted")
		exec(`UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"AUTO_CANARY"}' WHERE id=$1`, id)
		mustResolve(owner, early.ID, 4, "promoted")

	})
}
