package registry_test

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestSystemReleaseReachesOpenSession(t *testing.T) {
	for _, driver := range []string{"memory", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			var repo store.Repository
			var catalog registry.Store
			if driver == "memory" {
				mem := store.NewMemory()
				repo, catalog = mem, mem.AgentRegistry()
			} else {
				env := "LAMP_TEST_POSTGRES_DSN"
				dsn := os.Getenv(env)
				if dsn == "" {
					t.Skipf("set %s for integration tests", env)
				}
				db, err := sql.Open("postgres", dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				pg := store.NewPostgres(db)
				repo, catalog = pg, pg.AgentRegistry()
			}
			ctx := t.Context()
			id := fmt.Sprintf("system-release-%x", time.Now().UnixNano())
			owner := api.Scope{TenantID: id, UserID: "owner"}
			if _, _, err := repo.EnsureDot(ctx, owner); err != nil {
				t.Fatal(err)
			}
			seed := registry.Seed{Definition: registry.Definition{ID: id, Archetype: registry.TaskSpecialist, Visibility: registry.System}, Version: registry.Version{Version: 3, SystemPrompt: "first policy"}}
			if err := catalog.Seed(ctx, []registry.Seed{seed}); err != nil {
				t.Fatal(err)
			}
			if _, err := catalog.Install(ctx, owner, id, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			session, err := repo.OpenAgentSession(ctx, owner, id, "Already open")
			if err != nil || session.AgentVersion != 3 {
				t.Fatal(session, err)
			}
			seed.Version.Version, seed.Version.SystemPrompt = 6, "updated policy"
			if err := catalog.Seed(ctx, []registry.Seed{seed}); err != nil {
				t.Fatal(err)
			}
			loaded, err := repo.Get(ctx, owner, session.ID)
			if err != nil || loaded.ID != session.ID || loaded.AgentID != id || loaded.AgentVersion != 6 {
				t.Fatal(loaded, err)
			}
			current, err := catalog.Resolve(ctx, owner, loaded.AgentID, loaded.AgentVersion)
			if err != nil || current.Version.SystemPrompt != "updated policy" {
				t.Fatal(current, err)
			}
			if _, err = catalog.Resolve(ctx, owner, session.AgentID, session.AgentVersion); !errors.Is(err, api.ErrConflict) {
				t.Fatal("accepted superseded policy", err)
			}
		})
	}
}
