package evalhost

import (
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// Exercise the CLI environment's read-only catalog path, including authentication
// scope and optimistic revision checks, against the PostgreSQL registry.
func TestEvalSelectsPrivateDeploymentAgent(t *testing.T) {
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("deployment registry integration fixture required")
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		owner := api.Scope{TenantID: "eval-source-" + newUUID(), UserID: "author"}
		ctx := t.Context()
		r := store.NewPostgres(db)
		if _, _, err = r.EnsureDot(ctx, owner); err != nil {
			t.Fatal(err)
		}
		catalog := r.AgentRegistry()
		id := "eval-" + strings.ReplaceAll(newUUID(), "-", "")
		if _, err = catalog.Create(ctx, owner, registry.Definition{ID: id, Visibility: registry.Private}, registry.Version{SystemPrompt: "Use only case evidence."}); err != nil {
			t.Fatal(err)
		}
		t.Setenv("LAMP_EVAL_AGENT_DRIVER", "postgres")
		t.Setenv("LAMP_EVAL_AGENT_DSN", dsn)
		t.Setenv("LAMP_EVAL_TENANT_ID", owner.TenantID)
		t.Setenv("LAMP_EVAL_USER_ID", "foreign-user")
		env, err := OpenEvalEnvironment(ctx, "", "hermetic")
		if err != nil {
			t.Fatal(err)
		}
		defer env.Close()
		if _, err := env.SelectAgent(ctx, id, 1); !errors.Is(err, registry.ErrNotFound) {
			t.Fatal("foreign private agent", err)
		}
		t.Setenv("LAMP_EVAL_USER_ID", owner.UserID)
		got, err := env.SelectAgent(ctx, id, 1)
		if err != nil || got.AgentID != id || got.AgentVersion != 1 {
			t.Fatal(got, err)
		}
		s, err := env.Native().NewChatSession(ctx, eval.EpisodeRequest{AgentTarget: got})
		if err != nil {
			t.Fatal(err)
		}
		result, err := s.Turn(ctx, "Summarize the evidence.")
		if err != nil || result.AgentTarget != got {
			t.Fatal(result.AgentTarget, err)
		}
	})
}
