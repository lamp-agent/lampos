package evalhost

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func platformCases(t *testing.T, d *NativeEvalDriver) {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "benchmarks", "lamp-personal-bench", "platform.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	count := 0
	for sc.Scan() {
		var c eval.Case
		if err = json.Unmarshal(sc.Bytes(), &c); err != nil {
			t.Fatal(err)
		}
		count++
		t.Run(c.ID, func(t *testing.T) {
			req := eval.EpisodeRequest{CaseID: c.ID, Category: c.Category, Input: c.Input}
			r, err := d.RunEpisode(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			g, err := (graders.ProactiveAndGroupGrader{}).GradeEpisode(t.Context(), c, r)
			if err != nil || !g.Passed {
				t.Fatalf("grade %+v error %v output %s", g, err, r.Output)
			}
			r.Output = json.RawMessage(`{}`)
			g, err = (graders.ProactiveAndGroupGrader{}).GradeEpisode(context.Background(), c, r)
			if err == nil && g.Passed {
				t.Fatal("missing all platform evidence received a passing grade")
			}
		})
	}
	if err = sc.Err(); err != nil || count < 7 {
		t.Fatalf("platform table: cases=%d error=%v", count, err)
	}
}
func TestNativePlatformBusinessAndPulse(t *testing.T) {
	d, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	platformCases(t, d)
}
func TestNativePlatformBusinessAndPulsePostgres(t *testing.T) {
	if os.Getenv("LAMP_TEST_POSTGRES_DSN") == "" {
		t.Skip("requires dedicated eval PostgreSQL and Valkey")
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", "") // The trial owns its own ephemeral wrapping key.
	d := nativeEvalWithDataServices(t)
	d.Options.CrashPostgresDSN = os.Getenv("LAMP_TEST_POSTGRES_DSN")
	t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", "../../deploy/postgres/migrations")
	platformCases(t, d)
}

func TestPlatformGroupResolvesSelectedBlueprint(t *testing.T) {
	ctx := t.Context()
	env, err := OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Close(); err != nil {
			t.Error(err)
		}
	})
	owner := api.Scope{TenantID: "benchmark-publisher", UserID: "team"}
	catalog := store.NewMemory().AgentRegistry()
	for _, id := range []string{"auditor-a", "auditor-b"} {
		prompt := "Publish the " + id + " review."
		if _, err = catalog.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.TaskSpecialist, Visibility: registry.Private}, registry.Version{SystemPrompt: prompt}); err != nil {
			t.Fatal(err)
		}
		target, err := env.SelectCatalogAgent(ctx, catalog, owner, id, 1)
		if err != nil {
			t.Fatal(err)
		}
		observed := make(chan bool, 1)
		driver := env.Native().WithChatFixture("fixture", evalModelScript{stream: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			var sys strings.Builder
			for _, m := range r.Messages {
				if m.Role == api.System {
					for _, p := range m.Parts {
						sys.WriteString(p.Text)
					}
				}
			}
			observed <- strings.Contains(sys.String(), prompt)
			return evalSay(emit, "Room summary.")
		}})
		r, err := driver.RunEpisode(ctx, eval.EpisodeRequest{AgentTarget: target, Input: json.RawMessage(`{"scenario":"platform_group_mention","prompt":"Summarize the room."}`)})
		if err != nil {
			t.Fatal(err)
		}
		if r.AgentTarget != target {
			t.Fatalf("observed Agent %v, expected %v", r.AgentTarget, target)
		}
		select {
		case ok := <-observed:
			if !ok {
				t.Fatalf("%s system policy absent from provider input", id)
			}
		default:
			t.Fatal("model never called")
		}
	}
}
