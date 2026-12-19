package gateway

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestEvalRunsAuthorizedCurrentAgent(t *testing.T) {
	ctx := t.Context()
	for _, backend := range []string{"hermetic", "postgres-valkey"} {
		t.Run(backend, func(t *testing.T) {
			if backend == "postgres-valkey" {
				dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if dsn == "" || addr == "" {
					t.Skip("PostgreSQL and Valkey evaluation fixtures required")
				}
				t.Setenv("LAMP_EVAL_POSTGRES_DSN", dsn)
				t.Setenv("LAMP_EVAL_VALKEY_ADDR", addr)
				t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", filepath.Join("..", "deploy", "postgres", "migrations"))
			}
			env, err := OpenEvalEnvironment(ctx, "", backend)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := env.Close(); err != nil {
					t.Error(err)
				}
			}()
			owner := api.Scope{TenantID: "eval-source", UserID: "creator"}
			var catalog registry.Store = store.NewMemory().AgentRegistry()
			if _, err := catalog.Create(ctx, owner, registry.Definition{ID: "private-reporter", Visibility: registry.Private, Archetype: registry.TaskSpecialist}, registry.Version{SystemPrompt: "initial draft"}); err != nil {
				t.Fatal(err)
			}
			draft := registry.Version{SystemPrompt: "Inspect only the published evidence.", MemoryPolicy: registry.NoMemory, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"read_artifact"}},
				IFCPolicy: api.IFCCleanRoom, BlockUnaligned: true, AllowedEgressDomains: []string{"docs.example"}}
			cur, err := catalog.Publish(ctx, owner, "private-reporter", draft, 1)
			if err != nil {
				t.Fatal(err)
			}
			persona := "Give concise evidence summaries."
			if _, err := catalog.Install(ctx, owner, cur.AgentID, registry.InstallOptions{CustomPersonaOverride: persona}); err != nil {
				t.Fatal(err)
			}
			peer := api.Scope{TenantID: owner.TenantID, UserID: "other"}
			if _, err := env.SelectCatalogAgent(ctx, catalog, peer, cur.AgentID, 0); !errors.Is(err, registry.ErrNotFound) {
				t.Fatal("foreign private agent", err)
			}
			if _, err := env.SelectCatalogAgent(ctx, catalog, owner, cur.AgentID, 1); !errors.Is(err, api.ErrConflict) {
				t.Fatal("stale revision", err)
			}
			target, err := env.SelectCatalogAgent(ctx, catalog, owner, cur.AgentID, 0)
			if err != nil || target.AgentVersion != 2 {
				t.Fatal(target, err)
			}
			if _, err := catalog.Publish(ctx, owner, cur.AgentID, registry.Version{SystemPrompt: "changed after matrix startup"}, 2); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				trial, cancel := context.WithCancel(ctx)
				ep, err := env.Trial.BeginTrial(trial, eval.EpisodeRequest{AgentTarget: target})
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				if ep.Owner == owner || ep.Session.AgentID != cur.AgentID || ep.Session.Kind != harness.Task {
					cancel()
					t.Fatal("source/session isolation", ep.Session)
				}
				var request providers.ChatRequest
				ep.OnRequest = func(req providers.ChatRequest) { request = req }
				if err := ep.OpenReplay(trial, ep.Overrides, nil); err != nil {
					cancel()
					t.Fatal(err)
				}
				profile, err := ep.Harness.ResolveExecutionSpec(trial, ep.Session, ep.Overrides)
				if err != nil || profile.IFCPolicy != draft.IFCPolicy || !profile.BlockUnaligned || !slices.Equal(profile.AllowedEgressDomains, draft.AllowedEgressDomains) {
					cancel()
					t.Fatal("trial lost the selected Agent's IFC policy", err)
				}
				if err := ep.Turn(trial, "What is the evidence?"); err != nil {
					cancel()
					t.Fatal(err)
				}
				result, err := ep.Result()
				cancel()
				if err != nil || result.AgentTarget != target {
					t.Fatal(result.AgentTarget, err)
				}
				if len(request.Messages) < 2 || request.Messages[0].Parts[0].Text != draft.SystemPrompt ||
					!slices.ContainsFunc(request.Messages, func(m providers.Message) bool {
						return m.Role == api.System && len(m.Parts) > 0 && strings.Contains(m.Parts[0].Text, persona)
					}) {
					t.Fatal("selected instructions or persona missing")
				}
				if slices.ContainsFunc(request.Tools, func(tool providers.ToolDefinition) bool { return tool.Name == "search_memory" }) {
					t.Fatal("suite ceiling widened selected policy")
				}
			}
			source, err := catalog.Resolve(ctx, owner, cur.AgentID, 0)
			if err != nil || source.Version.Version != 3 || source.Binding.CustomPersonaOverride != persona || source.Binding.PrimarySessionID != "" {
				t.Fatal("source binding changed", source.Binding, err)
			}
		})
	}
}
