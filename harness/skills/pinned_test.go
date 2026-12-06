package skills

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

type digestEcho struct{}

func (digestEcho) RunSkillScript(_ context.Context, _ api.Scope, req ScriptRequest) (json.RawMessage, error) {
	return json.Marshal(req.BundleDigest)
}

func skillVersion(label, lane string) map[string]map[string]string {
	return map[string]map[string]string{"chart": {
		"SKILL.md":              "---\nname: chart\ndescription: Charts " + label + "\nsandbox: " + lane + "\ntools: [plot-" + label + "]\n---\nGuidance " + label,
		"scripts/render.py":     "# proof " + label + "\r\nprint(1)\r\n",
		"references/example.md": "# Example\nreference data " + label,
	}}
}

func TestAgentMountsUseDistinctCASDigestsForSameOwner(t *testing.T) {
	ctx := t.Context()
	store := skillbundle.NewMemory()
	root, err := NewMemoryWithStore(ctx, skillVersion("old", "headless"), digestEcho{}, store)
	if err != nil {
		t.Fatal(err)
	}
	oldDigest, _ := root.BundleDigest("chart")
	oldMount := []api.MountedSkill{{SkillName: "chart", BundleDigest: oldDigest}}
	original, err := root.Pinned(ctx, oldMount, api.AgentSandboxEphemeral)
	if err != nil {
		t.Fatal(err)
	}
	if err = root.install(ctx, skillVersion("new", "personal_computer")); err != nil {
		t.Fatal(err)
	}
	newDigest, _ := root.BundleDigest("chart")
	current, err := root.Pinned(ctx, []api.MountedSkill{{SkillName: "chart", BundleDigest: newDigest, AutoExposeReferences: true}}, api.AgentSandboxPersonal)
	if err != nil {
		t.Fatal(err)
	}
	// A fresh runtime resolves each agent's selected digest without a local alias.
	restarted, err := NewMemoryWithStore(ctx, nil, digestEcho{}, store)
	if err != nil {
		t.Fatal(err)
	}
	oldOnReplica, err := restarted.Pinned(ctx, oldMount, api.AgentSandboxEphemeral)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "same-user"}
	var wg sync.WaitGroup
	for _, tc := range []struct {
		view          *Registry
		digest, label string
		exposed       bool
	}{
		{original, oldDigest, "old", false}, {oldOnReplica, oldDigest, "old", false}, {current, newDigest, "new", true},
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			grants := []string{"chart", "another-agent-skill"}
			for i := 0; i < 12; i++ {
				entries := tc.view.Catalog(grants)
				if len(entries) != 1 || entries[0].Description != "Charts "+tc.label || (len(entries[0].References) > 0) != tc.exposed ||
					!slices.Equal(tc.view.DeclaredTools("chart"), []string{"plot-" + tc.label}) {
					t.Error("catalog escaped version", entries)
					return
				}
				for _, pair := range []struct{ name, args string }{
					{"load_skills", `{"skills":[{"skill_name":"chart"}]}`},
					{"inspect_skill_script", `{"skill":"chart","script":"scripts/render.py"}`},
					{"run_skill_script", `{"skill":"chart","script":"scripts/render.py"}`},
				} {
					result, err := tc.view.Invoke(ctx, owner, grants, providers.ToolCall{Name: pair.name, Arguments: pair.args})
					if err != nil {
						t.Error(err)
						return
					}
					switch pair.name {
					case "load_skills":
						if !strings.Contains(string(result), "Guidance "+tc.label) || strings.Contains(string(result), "reference data "+tc.label) != tc.exposed {
							t.Error("incorrect automatic references", string(result))
							return
						}
					case "inspect_skill_script":
						if !strings.Contains(string(result), "proof "+tc.label) || strings.Contains(string(result), `\r\n`) {
							t.Error("noncanonical inspection", string(result))
							return
						}
					case "run_skill_script":
						var digest string
						if json.Unmarshal(result, &digest) != nil || digest != tc.digest {
							t.Error("wrong execution version", string(result))
							return
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	explicit := providers.ToolCall{Name: "load_skills", Arguments: `{"skills":[{"skill_name":"chart","reference_paths":["references/example.md"]}]}`}
	out, err := original.Invoke(ctx, owner, []string{"chart"}, explicit)
	if err != nil || !strings.Contains(string(out), "reference data old") {
		t.Fatal("explicit reference", err, string(out))
	}
	if _, err = original.Pinned(ctx, []api.MountedSkill{{SkillName: "chart", BundleDigest: newDigest}}, api.AgentSandboxEphemeral); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("replaced immutable mount", err)
	}
}

func TestPinnedScriptRejectsLaneDigestAndMissingReceiptDigestBeforeReplay(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	jobs := &versionJobs{}
	root, err := NewMemory(skillVersion("old", "personal_computer"), jobs)
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := root.BundleDigest("chart")
	mounts := []api.MountedSkill{{SkillName: "chart", BundleDigest: digest}}
	call := providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"chart","script":"scripts/render.py"}`}
	allowed := []string{"chart"}
	for _, policy := range []string{api.AgentSandboxNone, api.AgentSandboxEphemeral, api.AgentSandboxClientEdge, api.AgentSandboxHybridEdge} {
		view, err := root.Pinned(ctx, mounts, policy)
		if err != nil {
			t.Fatal(err)
		}
		defs := view.Definitions(allowed)
		if slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == "run_skill_script" }) {
			t.Fatal("forbidden lane discovered")
		}
		if _, err = view.Invoke(ctx, owner, allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatal("sync lane escalation", err)
		}
		if _, err = view.StartJob(ctx, owner, "session", "operation", allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatal("async lane escalation", err)
		}
		if _, err = view.PollJob(ctx, owner, "session", "job", allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) || jobs.polls != 0 {
			t.Fatal("async poll reached forbidden lane", err, jobs.polls)
		}
	}
	view, err := root.Pinned(ctx, mounts, api.AgentSandboxPersonal)
	if err != nil {
		t.Fatal(err)
	}
	other := WithScriptVersion(ctx, skillbundle.Digest([]byte("different skill bundle")))
	if _, err = view.StartJob(other, owner, "session", "operation", allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) || jobs.script.Path != "" {
		t.Fatal("replayed other version", err)
	}
	if _, err = view.PollJob(other, owner, "session", "job", allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) || jobs.polls != 0 {
		t.Fatal("polled wrong version", err, jobs.polls)
	}
	jobs.job.ID = "job"
	if _, err = view.PollJob(ctx, owner, "session", "job", allowed, call); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("accepted digestless receipt", err)
	}
	call.Arguments = `{"skill":"other-agent","script":"scripts/render.py"}`
	if _, err = view.Invoke(ctx, owner, []string{"chart", "other-agent"}, call); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("other agent's skill", err)
	}
}
