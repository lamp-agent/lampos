package registry

import (
	"errors"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

func TestMemoryBlueprintCopiesAndIsolatedEvaluation(t *testing.T) {
	ctx := t.Context()
	source := NewMemory()
	o := api.Scope{TenantID: "tenant", UserID: "author"}
	v := Version{SystemPrompt: "private analysis", ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker},
		ToolPolicy: ToolPolicy{AllowedTools: []string{"web_search"}}, MountedSkills: []MountedSkill{{SkillName: "report", BundleDigest: skillbundle.Digest([]byte("release"))}}}
	first, err := source.Create(ctx, o, Definition{ID: "research"}, v)
	if err != nil {
		t.Fatal(err)
	}
	first.Version.ModelRoleOverrides["chat"] = providers.Judge
	v.ToolPolicy.AllowedTools[0] = "unexpected"
	first.Version.MountedSkills[0].SkillName = "mutated"
	frozen, err := source.Resolve(ctx, o, "research", 1)
	if err != nil || frozen.Version.ModelRoleOverrides["chat"] != providers.Worker || frozen.Version.ToolPolicy.AllowedTools[0] != "web_search" || frozen.Version.MountedSkills[0].SkillName != "report" {
		t.Fatal("caller modified the stored snapshot", err)
	}
	if _, err = source.Publish(ctx, o, "research", Version{SystemPrompt: "next"}); err != nil {
		t.Fatal(err)
	}
	selected, err := source.Resolve(ctx, o, "research", 2)
	if err != nil {
		t.Fatal(err)
	}
	trial := NewMemory()
	evalOwner := api.Scope{TenantID: "trial", UserID: "isolated"}
	if err = trial.InstallEvaluationAgent(ctx, evalOwner, selected); err != nil {
		t.Fatal(err)
	}
	current, err := trial.Resolve(ctx, evalOwner, "research", 0)
	if err != nil || current.Version.Version != 2 || current.Version.SystemPrompt != "next" {
		t.Fatal(current, err)
	}
	if _, err = trial.Resolve(ctx, evalOwner, "research", 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("resolved a superseded revision", err)
	}
	if _, err = source.Resolve(ctx, evalOwner, "research", 0); !errors.Is(err, ErrNotFound) {
		t.Fatal("trial imported a live binding", err)
	}
}

func TestConnectorScopesAcrossBlueprintRevisions(t *testing.T) {
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	store := NewMemory()
	pinnedScopes := map[string][]string{"github": {"read:user", "repo", "repo"}, "slack": {"chat:write"}}
	prior, err := store.Create(t.Context(), owner, Definition{ID: "scope-test"}, Version{
		SystemPrompt: "Read approved records",
		ToolPolicy:   ToolPolicy{ConnectorScopes: pinnedScopes},
	})
	if err != nil {
		t.Fatal(err)
	}
	pinnedScopes["github"][0] = "changed"
	stored, err := store.Resolve(t.Context(), owner, "scope-test", 1)
	if err != nil || !slices.Equal(stored.Version.ToolPolicy.ConnectorScopes["github"], []string{"read:user", "repo"}) {
		t.Fatalf("stored grants changed or were not normalized: %+v, %v", stored.Version.ToolPolicy.ConnectorScopes, err)
	}
	current, err := store.Publish(t.Context(), owner, "scope-test", Version{
		SystemPrompt: "Read public profiles",
		ToolPolicy:   ToolPolicy{ConnectorScopes: map[string][]string{"github": {"read:user", "user:email"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, grant := range []Version{sessionBehavior(current, prior.Version, true), pinnedPlatformVersion(current, prior.Version)} {
		if got := grant.ToolPolicy.ConnectorScopes; len(got) != 1 || !slices.Equal(got["github"], []string{"read:user"}) {
			t.Fatalf("pinned grants did not intersect with current grants: %+v", got)
		}
	}
}
func TestSessionBindingRollsBackBootstrapOnFailure(t *testing.T) {
	r := NewMemory()
	seeds, err := Builtins()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err = r.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "t", UserID: "u"}
	err = r.WithSessionBinding(ctx, o, DefaultAgentID, func(Definition, Binding, int) (string, error) { return "", api.ErrConflict })
	if !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if bindings, err := r.Bindings(ctx, o); err != nil || len(bindings) != 0 {
		t.Fatal("partial binding after failed session insert", bindings, err)
	}
}

func TestRejectUntrustedBlueprintFields(t *testing.T) {
	ctx := t.Context()
	r := NewMemory()
	o := api.Scope{TenantID: "tenant", UserID: "owner"}
	for _, d := range []Definition{{ID: "dot-default"}, {ID: "new-agent", OwnerUserID: "other"}, {ID: "new-agent", Visibility: System},
		{ID: "new-agent", LatestVersion: 8}, {ID: "new-agent", Status: "ARCHIVED"}} {
		if _, err := r.Create(ctx, o, d, Version{SystemPrompt: "hello"}); err == nil {
			t.Errorf("accepted server-owned field in %+v", d)
		}
	}
	for _, v := range []Version{
		{SystemPrompt: "hello", Version: 1},
		{SystemPrompt: "hello", AgentID: "other"},
		{SystemPrompt: "hello", SandboxPolicy: "UNRESTRICTED"},
		{SystemPrompt: "hello", MemoryPolicy: "CROSS_TENANT"},
		{SystemPrompt: "hello", IFCPolicy: "disabled"},
		{SystemPrompt: "hello", AllowedEgressDomains: []string{"*.example"}},
		{SystemPrompt: "hello", AllowedEgressDomains: []string{"https://docs.example"}},
		{SystemPrompt: "hello", AllowedEgressDomains: slices.Repeat([]string{"docs.example"}, 129)},
		{SystemPrompt: "hello", ToolPolicy: ToolPolicy{AllowedTools: []string{"*"}}},
		{SystemPrompt: "hello", ModelRoleOverrides: map[string]providers.Role{"chat": "external-url"}},
		{SystemPrompt: "hello", MountedSkills: []MountedSkill{{SkillName: "dynamic", BundleDigest: "latest"}}},
	} {
		if _, err := r.Create(ctx, o, Definition{ID: "new-agent"}, v); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted invalid version or unexpected error: %v", err)
		}
	}
}

func TestSessionIFCPolicyCannotWidenCurrentOrPinnedGrant(t *testing.T) {
	strict := Version{Version: 2, IFCPolicy: api.IFCStrictHITL, BlockUnaligned: true, AllowedEgressDomains: []string{"billing.example", "docs.example"}}
	audit := Version{Version: 1, IFCPolicy: api.IFCAuditOnly, AllowedEgressDomains: []string{"docs.example", "reports.example"}}
	for _, live := range []bool{false, true} {
		for _, v := range []Version{sessionBehavior(strict, audit, live), sessionBehavior(audit, strict, live)} {
			if v.IFCPolicy != api.IFCStrictHITL || !v.BlockUnaligned || !slices.Equal(v.AllowedEgressDomains, []string{"docs.example"}) {
				t.Fatal("pinned or current grant widened", v)
			}
		}
	}
}
