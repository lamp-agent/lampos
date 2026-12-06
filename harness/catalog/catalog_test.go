package catalog_test

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/catalog"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

func TestReleasePublishesFiveReproduciblePinnedSkills(t *testing.T) {
	ctx := t.Context()
	specs, err := catalog.Builtins()
	if err != nil || len(specs) != 5 {
		t.Fatalf("catalog size %d: %v", len(specs), err)
	}
	packs := catalog.BuiltinSkillPackages()
	cas := skillbundle.NewMemory()
	r, err := skills.NewMemoryWithStore(ctx, packs, nil, cas)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	tracks := map[string]bool{}
	// The v1 packs are immutable release artifacts shared by every replica.
	pins := map[string]string{
		"sys.deep-researcher": "sha256:99af08bb372ac13bc219f426243678e9302ccc47281e73034a5bc21b2ef3524d",
		"sys.cross-verifier":  "sha256:9c12c56542f80f377bc70b695ae9ff675e81a218126e9131c88d6c13b6c000cf",
		"sys.code-reviewer":   "sha256:53ad7e98d26043d8cc7d27a4f38f932997d8e2297ffc95ea30b55d668d3e7bb8",
		"sys.travel-planner":  "sha256:18cf9a8cda45b9b6bda07d65e5757a76aa3c026b815b8fc439552ba933919e64",
		"sys.data-analyst":    "sha256:0ec843b677b3737d60cc1136eada4b07c1e0863c6472fc98fe04ddc320c549bc",
	}
	for _, s := range specs {
		if names[s.ID] || tracks[s.Track] || !api.IsSystemAgentID(s.ID) || s.Version != 1 || s.MaxSummaryTokens != 800 || s.DisplayName == "" || s.Description == "" || s.MaxSteps <= 0 {
			t.Fatalf("invalid specialist %s", s.ID)
		}
		names[s.ID], tracks[s.Track] = true, true
		if !strings.Contains(s.SystemPrompt, s.SkillName) {
			t.Errorf("%s: missing skill instruction", s.ID)
		}
		for _, tool := range s.AlwaysLoadedTools {
			if !slices.Contains(s.AllowedTools, tool) {
				t.Errorf("%s exposes undeclared tool %s", s.ID, tool)
			}
		}
		digest, ok := r.BundleDigest(s.SkillName)
		if !ok || digest != s.BundleDigest || digest != pins[s.ID] {
			t.Fatalf("%s release pin mismatch: %s", s.ID, digest)
		}
		archive, err := cas.OpenBundle(ctx, s.BundleDigest)
		if err != nil {
			t.Fatal(err)
		}
		contents := map[string]string{}
		name, err := skillbundle.ReadManifest(ctx, s.BundleDigest, archive, func(path string, _ int64, r io.Reader) error {
			data, err := io.ReadAll(r)
			contents[path] = string(data)
			return err
		})
		archive.Close()
		if name != s.SkillName || err != nil || !maps.Equal(contents, packs[s.SkillName]) {
			t.Fatalf("archive %s: %v", name, err)
		}
		view, err := r.Pinned(ctx, []api.MountedSkill{{SkillName: s.SkillName, BundleDigest: digest, AutoExposeReferences: true}}, s.SandboxPolicy)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := view.Invoke(ctx, api.Scope{TenantID: "tenant", UserID: "user"}, []string{s.SkillName}, providers.ToolCall{Name: "load_skills", Arguments: `{"skills":[{"skill_name":"` + s.SkillName + `"}]}`})
		if err != nil || !bytes.Contains(payload, []byte(`"guidance"`)) {
			t.Fatalf("load %s: %s %v", name, payload, err)
		}
	}
	// Mounting one catalogue or returning an editable studio draft must never
	// let a caller mutate the cached release used by other tenants and replicas.
	before := specs[0].SystemPrompt
	specs[0].SystemPrompt = "mutated"
	specs[0].AllowedTools[0] = "arbitrary"
	specs[0].InputSchema[0] = '!'
	packs[specs[0].SkillName]["SKILL.md"] = "overwritten"
	again, err := catalog.Builtins()
	if err != nil || again[0].SystemPrompt != before || slices.Contains(again[0].AllowedTools, "arbitrary") || !json.Valid(again[0].InputSchema) || catalog.BuiltinSkillPackages()[specs[0].SkillName]["SKILL.md"] == "overwritten" {
		t.Fatal("shared mutable release")
	}
}

func TestDelegationContracts(t *testing.T) {
	all, err := catalog.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	var schemas tools.SchemaCache
	for _, s := range all {
		t.Run(s.ID, func(t *testing.T) {
			spec := func(schema []byte, args string, ok bool) {
				t.Helper()
				if err := schemas.Validate(providers.ToolDefinition{Name: "case", Parameters: schema}, []byte(args)); (err == nil) != ok {
					t.Fatalf("unexpected validation %v for %s", err, args)
				}
			}
			spec(s.InputSchema, `{}`, false)
			spec(s.InputSchema, `{"task":" ","constraints":{"max_budget_cents":5}}`, false)
			spec(s.InputSchema, `{"task":"go","impersonate":"other"}`, false)
			switch s.ID {
			case "sys.travel-planner":
				spec(s.InputSchema, `{"task":"visits"}`, false)
				spec(s.InputSchema, `{"task":"visits","constraints":{"max_budget_cents":9007199254740992}}`, false)
				spec(s.InputSchema, `{"task":"visits","constraints":{"max_budget_cents":5000,"required_pois":["A"],"min_transit_minutes":10}}`, true)
			case "sys.data-analyst":
				spec(s.InputSchema, `{"task":"sum","artifact_ids":["x"],"constraints":{"format":"sqlite","column":"price"}}`, false)
				spec(s.InputSchema, `{"task":"sum","artifact_ids":["x"],"constraints":{"format":"sqlite","column":"price","table":"sales"}}`, true)
				spec(s.InputSchema, `{"task":"sum","artifact_ids":["x","y"],"constraints":{"format":"csv","column":"price"}}`, false)
			default:
				spec(s.InputSchema, `{"task":"inspect","context":{},"artifact_ids":["a"]}`, true)
			}
			spec(s.OutputSchema, `{"status":"DONE","confidence":0.75,"executive_summary":"Supported by both sources.","citations":["a","b"],"detail":"background"}`, true)
			spec(s.OutputSchema, `{"status":"DONE","confidence":1.1,"executive_summary":"ok","citations":[]}`, false)
			spec(s.OutputSchema, `{"status":"DONE","confidence":0.5,"executive_summary":"ok","citations":[],"detail_artifact_uri":"artifact://forged"}`, false)
		})
	}
}

func TestConcurrentReadersCannotChangeRelease(t *testing.T) {
	first, err := catalog.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	tests := make(chan bool, 8)
	for range 8 {
		go func() {
			spec, err := catalog.Builtins()
			ok := err == nil && reflect.DeepEqual(spec, first)
			if err == nil {
				spec[0].AllowedTools[0] = "changed"
			}
			tests <- ok
		}()
	}
	for range 8 {
		if !<-tests {
			t.Fatal("nonrepeatable release")
		}
	}
}
