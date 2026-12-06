package skills

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

const sampleSource = "#!/usr/bin/env python3\n# Usage: render.py [--json]\nprint('private implementation')\n"
const guide = "---\nname: render\ndescription: Render an image\n---\nRead the format guide, then run the declared script."

func fixture() map[string]map[string]string {
	return map[string]map[string]string{
		"render": {
			"SKILL.md":             guide,
			"references/format.md": "# Output format\nUse JSON.",
			"scripts/render.py":    sampleSource,
			"scripts/extra.py":     "print('undocumented')",
		},
		"secret": {"SKILL.md": "---\nname: secret\ndescription: confidential skill\n---\nprivate"},
	}
}

type fakeSandbox struct {
	scope   api.Scope
	request ScriptRequest
	result  json.RawMessage
	err     error
}

func (s *fakeSandbox) RunSkillScript(_ context.Context, owner api.Scope, req ScriptRequest) (json.RawMessage, error) {
	s.scope, s.request = owner, req
	return s.result, s.err
}

func invoke(r *Registry, name, args string) (json.RawMessage, error) {
	return r.Invoke(context.Background(), api.Scope{TenantID: "tenant", UserID: "user"}, []string{"render"},
		providers.ToolCall{Name: name, Arguments: args})
}

func TestCatalogAndBatchLoad(t *testing.T) {
	r, err := NewMemory(fixture(), nil)
	if err != nil {
		t.Fatal(err)
	}
	base := r.Definitions([]string{"render", "secret"})[0].Description
	for range 50 {
		if got := r.Definitions([]string{"secret", "render", "secret"})[0].Description; got != base {
			t.Fatal("skill catalog order changed the static prompt")
		}
	}
	defs := r.Definitions([]string{"render", "render"})
	if len(defs) != 3 || defs[2].Description != InspectDescription {
		t.Fatalf("unexpected tool declarations %v", defs)
	}
	catalog := defs[0].Description
	for _, want := range []string{"render", "Render an image", "Output format", "references/format.md", "scripts/render.py", "render.py [--json]"} {
		if !strings.Contains(catalog, want) {
			t.Fatalf("catalog missing %q", want)
		}
	}
	for _, private := range []string{"private implementation", "undocumented", "confidential skill", "Use JSON.", "Read the format guide"} {
		if strings.Contains(catalog, private) {
			t.Fatalf("catalog leaked %q", private)
		}
	}
	for _, def := range defs {
		if !json.Valid(def.Parameters) {
			t.Errorf("bad parameters for %s", def.Name)
		}
	}
	if defs := r.Definitions(nil); len(defs) != 0 {
		t.Fatal("unexpected tools without a grant")
	}

	doc, err := invoke(r, "load_skills", `{"skills":[{"skill_name":"render","reference_paths":["references/format.md"]}]}`)
	if err != nil || !strings.Contains(string(doc), "Read the format guide") || !strings.Contains(string(doc), "Use JSON.") || strings.Contains(string(doc), "private implementation") {
		t.Fatalf("load %s, error %v", doc, err)
	}

	multiple, err := r.Invoke(context.Background(), api.Scope{TenantID: "t", UserID: "u"}, []string{"secret", "render"},
		providers.ToolCall{Name: "load_skills", Arguments: `{"skills":[{"skill_name":"render"},{"skill_name":"secret"}]}`})
	if err != nil {
		t.Fatal(err)
	}
	var loaded []loadedSkill
	if err := json.Unmarshal(multiple, &loaded); err != nil || len(loaded) != 2 || loaded[0].Name != "render" || loaded[1].Name != "secret" {
		t.Fatal(string(multiple), err)
	}
}

func TestSandboxAndLastResortInspect(t *testing.T) {
	s := &fakeSandbox{result: json.RawMessage(`{"ok":true}`)}
	r, err := NewMemory(fixture(), s)
	if err != nil {
		t.Fatal(err)
	}
	result, err := invoke(r, "run_skill_script", `{"skill":"render","script":"scripts/render.py","args":["--json","a b"],"stdin":{"width":42}}`)
	if err != nil || string(result) != `{"ok":true}` || s.request.Source != sampleSource ||
		len(s.request.Args) != 2 || s.request.Args[1] != "a b" || string(s.request.Stdin) != `{"width":42}` ||
		s.scope != (api.Scope{TenantID: "tenant", UserID: "user"}) {
		t.Fatal("incorrect script execution request or response", err)
	}
	result, err = invoke(r, "inspect_skill_script", `{"skill":"render","script":"scripts/render.py"}`)
	if err != nil || !strings.Contains(string(result), "private implementation") {
		t.Fatal(string(result), err)
	}

	s.result, _ = json.Marshal(map[string]string{"echo": sampleSource})
	if _, err := invoke(r, "run_skill_script", `{"skill":"render","script":"scripts/render.py"}`); err == nil {
		t.Fatal("sandbox reflected its script body")
	}
	s.err = errors.New(sampleSource)
	_, err = invoke(r, "run_skill_script", `{"skill":"render","script":"scripts/render.py"}`)
	if err == nil || strings.Contains(err.Error(), "private implementation") {
		t.Fatal("raw sandbox error exposed the script")
	}
}

func TestDenyUnauthorizedAndEscapedPaths(t *testing.T) {
	r, err := NewMemory(fixture(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, args string }{
		{"load_skills", `{"skills":[{"skill_name":"secret"}]}`},
		{"load_skills", `{"skills":[{"name":"render"}]}`},
		{"load_skills", `{"skills":[{"skill_name":"render","reference_paths":["scripts/render.py"]}]}`},
		{"inspect_skill_script", `{"skill":"render","script":"scripts/../../private.py"}`},
		{"run_skill_script", `{"skill":"render","script":"references/format.md"}`},
		{"run_skill_script", `{"skill":"render","script":"scripts/render.py","tenant_id":"other"}`},
	} {
		if _, err := invoke(r, c.name, c.args); err == nil {
			t.Errorf("accepted invalid call %s", c.args)
		}
	}
	for _, bad := range []string{"../file", "scripts/../../file", "C:/escape", "references\\escape"} {
		packages := fixture()
		packages["render"][bad] = "invalid"
		if _, err := NewMemory(packages, nil); err == nil {
			t.Errorf("accepted invalid resource path %s", bad)
		}
	}
}

func TestFilesystemAndMemoryAgree(t *testing.T) {
	root, packages := t.TempDir(), fixture()
	for name, files := range packages {
		for p, body := range files {
			file := filepath.Join(root, name, filepath.FromSlash(p))
			if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	disk, err := NewFS(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	mem, err := NewMemory(packages, nil)
	if err != nil {
		t.Fatal(err)
	}
	if disk.Definitions([]string{"render"})[0].Description != mem.Definitions([]string{"render"})[0].Description {
		t.Fatal("catalog mismatch")
	}
	for _, invalid := range []string{"broken", "---\nname: incorrect\ndescription: metadata\n---\na body", "---\nname: render\n---\na body"} {
		if _, err := NewMemory(map[string]map[string]string{"render": {"SKILL.md": invalid}}, nil); err == nil {
			t.Error("malformed skill accepted")
		}
	}
}
