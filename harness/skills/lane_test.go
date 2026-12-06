package skills

import (
	"context"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestManifestAloneSelectsScriptLane(t *testing.T) {
	for _, tc:=range []struct {
		metadata, want string
	}{
		{"", "headless"}, {"sandbox: personal_computer\n", "personal_computer"}, {"sandbox: unknown\n", "headless"},
	} {
		pkg := map[string]map[string]string{"chart": {"SKILL.md": "---\nname: chart\ndescription: Chart rendering\ntools: [search, plot]\n" + tc.metadata + "---\nCreate a chart.", "scripts/render.py": "print(1)"}}
		sandbox := &fakeSandbox{result: []byte(`{"ok":true}`)}
		r, err := NewMemory(pkg, sandbox)
		if err != nil {
			t.Fatal(err)
		}
		scope := api.Scope{TenantID: "org", UserID: "user"}
		c := providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"chart","script":"scripts/render.py"}`}
		if _, err = r.Invoke(context.Background(), scope, []string{"chart"}, c); err != nil {
			t.Fatal(err)
		}
		tools := r.DeclaredTools("chart")
		if sandbox.request.Sandbox != tc.want || sandbox.scope != scope || len(tools) != 2 || tools[0] != "plot" {
			t.Fatal(sandbox.request, tools)
		}
		c.Arguments = `{"skill":"chart","script":"scripts/render.py","sandbox":"personal_computer"}`
		if _, err = r.Invoke(context.Background(), scope, []string{"chart"}, c); err == nil {
			t.Fatal("caller selected its own lane")
		}
	}
}
