package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/providers"
)

func TestPublishedSkillMountFencesGuidanceAndDeferredTools(t *testing.T) {
	for _, change := range []string{"bundle_digest", "auto_expose_references"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			const name = "lamp-workspace-inventory"
			const op = "mcp_beta__lookup"
			var requests []providers.ChatRequest
			var loadID string
			f := newAgentSpecFixture(t, func(_ context.Context, _ providers.Role, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				requests = append(requests, q)
				if len(requests) == 1 && loadID != "" {
					return batch(emit, call(loadID, "load_skills", `{"skills":[{"skill_name":"lamp-workspace-inventory"}]}`))
				}
				return finish(emit)
			})
			f.h.cfg.ActiveToolThreshold = 1
			v := f.bVersion
			files := registry.BuiltinSkillPackages()[name]
			files["SKILL.md"] = "---\nname: " + name + "\ndescription: test skill\nsandbox: personal_computer\ntools: [" + op + "]\n---\n"
			files["references/output.md"] = "private reference contents"
			publish := func() {
				t.Helper()
				if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v); err != nil {
					t.Fatal(err)
				}
			}
			install := func(guide string) {
				t.Helper()
				snapshot := make(map[string]string)
				for path, text := range files {
					snapshot[path] = text
				}
				snapshot["SKILL.md"] += guide
				b, err := bundler.Build(ctx, name, snapshot)
				if err != nil {
					t.Fatal(err)
				}
				key, err := skillbundle.ObjectKey(b.Digest)
				if err != nil {
					t.Fatal(err)
				}
				if err := f.bundles.Put(ctx, key, skillbundle.MediaType, b.Data); err != nil {
					t.Fatal(err)
				}
				v.MountedSkills = []registry.MountedSkill{{SkillName: name, BundleDigest: b.Digest, AutoExposeReferences: true}}
			}
			turn := func(id string) providers.ChatRequest {
				t.Helper()
				loadID, requests = id, nil
				if err := f.h.RunTurn(ctx, f.b.Owner, f.b.ID, TurnInput{Text: "continue"}, nil); err != nil {
					t.Fatal(err)
				}
				want := 1
				if id != "" {
					want++
				}
				if len(requests) != want {
					t.Fatalf("got %d model calls, want %d", len(requests), want)
				}
				return requests[want-1]
			}
			check := func(q providers.ChatRequest, guidance string, reference, mounted bool) {
				t.Helper()
				history, err := json.Marshal(q.Messages)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(history), guidance) || strings.Contains(string(history), files["references/output.md"]) != reference || hasDefinition(q, op) != mounted {
					t.Fatalf("wrong projected guidance, references or schema after publication: %s; tool mounted=%t", history, hasDefinition(q, op))
				}
			}
			install("first edition private guidance")
			publish()
			check(turn("first"), "first edition private guidance", true, true)
			v.SystemPrompt += " This is the new prompt."
			publish()
			check(turn(""), "first edition private guidance", true, true)
			wantedGuide := "first edition private guidance"
			if change == "bundle_digest" {
				wantedGuide = "second edition private guidance"
				install(wantedGuide)
			} else {
				v.MountedSkills[0].AutoExposeReferences = false
			}
			publish()
			q := turn("")
			check(q, "call load_skills to reload", false, false)
			history, _ := json.Marshal(q.Messages)
			if strings.Contains(string(history), "first edition private guidance") {
				t.Fatal("previous guidance remained in the model context")
			}
			check(turn("fresh"), wantedGuide, change == "bundle_digest", true)
		})
	}
}
