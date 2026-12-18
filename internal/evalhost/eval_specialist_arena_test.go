package evalhost

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

type revisionModel struct {
	specialistModelFixture
	sawCandidate bool
}

func (m *revisionModel) Stream(ctx context.Context, r providers.ChatRequest, e func(providers.ChatDelta) error) error {
	for _, v := range r.Messages {
		if v.Role == api.System {
			for _, p := range v.Parts {
				if strings.Contains(p.Text, "Check the declared fixture.") {
					m.sawCandidate = true
				}
			}
		}
	}
	return m.specialistModelFixture.Stream(ctx, r, e)
}
func TestSpecialistArenaIsolatedPostgresBindsActualCandidate(t *testing.T) {
	primary, arena, redis := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_ARENA_SEPARATE_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if primary == "" || arena == "" || redis == "" {
		t.Skip("requires separate primary/arena PostgreSQL databases and Valkey")
	}
	t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", filepath.Join("..", "..", "deploy", "postgres", "migrations"))
	t.Setenv("LAMP_EVAL_POSTGRES_DSN", arena)
	t.Setenv("LAMP_EVAL_VALKEY_ADDR", redis)
	t.Setenv("LAMP_SPECIALIST_ADMINS", `[{"tenant_id":"ops","user_id":"release"}]`)
	ctx := t.Context()
	owner := api.Scope{TenantID: "ops", UserID: "release"}
	source, _, drop, err := gateway.OpenIsolatedEvalSchema(ctx, primary)
	if err != nil {
		t.Fatal(err)
	}
	defer drop()
	catalog := registry.NewPostgres(source)
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = catalog.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	env, err := OpenEvalEnvironment(ctx, "", "postgres-valkey")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	if err = env.VerifyArenaIsolation(ctx, source); err != nil {
		t.Fatal(err)
	}
	model := new(revisionModel)
	env.Trial.Options.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }
	bind := env.ArenaDrivers(catalog, skillbundle.NewMemory(), func(context.Context, api.Scope, string) (wire.Policy, error) { return wire.Policy{Enabled: true}, nil })
	const name = "sys.deep-researcher"
	var data []byte
	if err = source.QueryRowContext(ctx, `SELECT to_jsonb(v)-'lifecycle_state'-'rolled_back'-'parent_version'-'specialist_badge' FROM agent_versions v WHERE agent_id=$1 AND version=1`, name).Scan(&data); err != nil {
		t.Fatal(err)
	}
	var bp map[string]any
	if err = json.Unmarshal(data, &bp); err != nil {
		t.Fatal(err)
	}
	for v := 1; v <= 2; v++ {
		if v == 2 {
			bp["version"] = v
			bp["system_prompt"] = bp["system_prompt"].(string) + "\nCheck the declared fixture."
			data, err = json.Marshal(bp)
			if err != nil {
				t.Fatal(err)
			}
		}
		target := eval.AgentTarget{AgentID: name, AgentVersion: v}
		d, err := bind(ctx, owner, target, data)
		if err != nil {
			t.Fatalf("bind v%d: %v", v, err)
		}
		r, err := d.RunEpisode(ctx, eval.EpisodeRequest{Mode: "agent-api", AgentTarget: target, Trial: 1, Category: "specialist", CaseID: "actual", Input: json.RawMessage(`{"scenario":"chat","prompt":"Return a JSON answer."}`)})
		if err != nil {
			t.Fatalf("execute v%d: %v", v, err)
		}
		if r.AgentTarget != target || r.PresentationText != `{"answer":"measured"}` || model.sawCandidate != (v == 2) {
			t.Fatalf("wrong v%d behavior, got %v %q", v, r.AgentTarget, r.PresentationText)
		}
	}
	live, err := catalog.Get(ctx, owner, name, 0)
	if err != nil || live.Version.Version != 1 {
		t.Fatalf("source release mutated: %d %v", live.Version.Version, err)
	}
}
