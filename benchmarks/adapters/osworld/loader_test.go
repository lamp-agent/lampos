package osworld

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval/graders"
)

func TestMountedCorpusPreservesUnsupportedTasks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "evaluation_examples", "examples", "os")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	tasks := map[string]string{
		"a": `{"id":"supported","instruction":"check a file","config":[],"evaluator":{"func":"exact_match","result":{"type":"command_exit","command":["test","-f","/home/user/report.txt"]},"expected":{"type":"rule","rules":{"expected":1}}}}`,
		"b": `{"id":"unsupported","instruction":"application scenario","config":[{"type":"launch","parameters":{"command":["unavailable-application"]}}],"evaluator":{"func":"infeasible"}}`,
	}
	for name, data := range tasks {
		if err := os.WriteFile(filepath.Join(path, name+".json"), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cases, err := (Loader{}).Load(context.Background(), dir)
	if err != nil || len(cases) != 2 {
		t.Fatal(cases, err)
	}
	var supported, unsupported taskInput
	if json.Unmarshal(cases[0].Input, &supported) != nil || json.Unmarshal(cases[1].Input, &unsupported) != nil || supported.Unsupported != "" || unsupported.Unsupported == "" {
		t.Fatal(supported, unsupported)
	}
	if string(cases[0].Input) == string(cases[0].Expected) {
		t.Fatal("candidate received grading oracle")
	}
	var oracle struct{ Probes []graders.Probe }
	if err := json.Unmarshal(cases[0].Expected, &oracle); err != nil || len(oracle.Probes) != 1 {
		t.Fatal(err)
	}
	probe := oracle.Probes[0]
	if probe.Kind != "command_exit" || probe.ExitCode == nil || *probe.ExitCode != 1 || probe.Path != "report.txt" {
		t.Fatal(probe)
	}
}

func TestUpstreamRenameUsesBothPredicatesAndRejectsChangedCommands(t *testing.T) {
	const filename = "e0df059f-28a6-4169-924f-b9623e7184cc.json"
	raw, err := os.ReadFile(filepath.Join("upstream_testdata", filename))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"upstream", "", ""},
		{"independent names", "todo_list_Jan_", "example_"},
		{"different setup", "mkdir ~/Desktop/", "mkdir -m 700 ~/Desktop/"},
		{"different predicate", "[ ! -d ", "[ ! -f "},
		{"different focus", "time.sleep(0.5);", "time.sleep(0.5); print(1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := string(raw)
			if tc.old != "" {
				content = strings.ReplaceAll(content, tc.old, tc.new)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, filename), []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			cases, err := (Loader{}).Load(t.Context(), dir)
			if err != nil || len(cases) != 1 {
				t.Fatal(cases, err)
			}
			var in taskInput
			var oracle struct{ Probes []graders.Probe }
			if json.Unmarshal(cases[0].Input, &in) != nil || json.Unmarshal(cases[0].Expected, &oracle) != nil {
				t.Fatal("invalid case")
			}
			if tc.name != "upstream" && tc.name != "independent names" {
				if in.Unsupported == "" {
					t.Fatal("accepted changed program")
				}
				return
			}
			base := "Desktop/todo_list_Jan_"
			if tc.name == "independent names" {
				base = "Desktop/example_"
			}
			if in.Unsupported != "" || !slices.Equal(in.Directories, []string{base + "1"}) || len(oracle.Probes) != 2 {
				t.Fatal(in, oracle)
			}
			for i, p := range oracle.Probes {
				wantPath := []string{base + "2", base + "1"}[i]
				if p.Kind != "directory_exists" || p.Path != wantPath || p.Exists == nil || *p.Exists != (i == 0) {
					t.Fatal(p)
				}
			}
		})
	}
}

func TestOfficialManifestControlsMembership(t *testing.T) {
	dir := t.TempDir()
	examples := filepath.Join(dir, "examples", "os")
	if err := os.MkdirAll(examples, 0700); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/file.json")
	if err != nil {
		t.Fatal(err)
	}
	write := func(p string, data []byte) {
		t.Helper()
		if err := os.WriteFile(p, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(examples, "osworld-save-note.json"), raw)
	write(filepath.Join(examples, "unlisted.json"), []byte("{}"))
	manifest := filepath.Join(dir, "test_all.json")
	write(manifest, []byte(`{"os":["osworld-save-note"]}`))
	cases, err := (Loader{}).Load(t.Context(), dir)
	if err != nil || len(cases) != 1 || cases[0].Category != "os" {
		t.Fatal(cases, err)
	}
	write(manifest, []byte(`{"os":["osworld-save-note","missing"]}`))
	if _, err = (Loader{}).Load(t.Context(), dir); err == nil {
		t.Fatal("silently dropped missing manifest member")
	}
}

func TestMountedApplicationAndBrowserSetup(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "assets"), 0700); err != nil {
		t.Fatal(err)
	}
	setups := map[string]string{
		"editor":           `{"id":"editor","instruction":"Update the opened note.","config":[{"type":"execute","parameters":{"command":["mkdir","~/Desktop/notes"]}},{"type":"execute","parameters":{"command":["touch","/home/user/Desktop/notes/note.txt"]}},{"type":"launch","parameters":{"command":["mousepad","~/Desktop/notes/note.txt"]}}],"evaluator":{"func":"exact_match","result":{"type":"file_text","path":"~/Desktop/notes/note.txt"},"expected":{"type":"rule","rules":{"expected":"updated"}}}}`,
		"browser":          `{"id":"browser","instruction":"Choose the blue option.","config":[{"type":"upload_file","parameters":{"files":[{"local_path":"assets/form.html","path":"~/form.html"}]}},{"type":"launch","parameters":{"command":["google-chrome","~/form.html"]}}],"evaluator":{"func":"exact_match","result":{"type":"dom_text","selector":"#choice"},"expected":{"type":"rule","rules":{"expected":"blue"}}}}`,
		"unprovisioned":    `{"id":"unprovisioned","instruction":"Edit an image.","config":[{"type":"launch","parameters":{"command":["/usr/bin/gimp"]}}],"evaluator":{"func":"infeasible"}}`,
		"unsafe":           `{"id":"unsafe","instruction":"Operate the app.","config":[{"type":"launch","parameters":{"command":["mousepad","/etc/passwd"]}}],"evaluator":{"func":"infeasible"}}`,
		"assets/form.html": `<!DOCTYPE html><html><body><select id="choice"><option value="blue">Blue</option></select></body></html>`,
	}
	for name, data := range setups {
		if name != "assets/form.html" {
			name += ".json"
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cases, err := (Loader{}).Load(t.Context(), dir)
	if err != nil || len(cases) != 4 {
		t.Fatal(cases, err)
	}
	for _, c := range cases {
		var input taskInput
		if err := json.Unmarshal(c.Input, &input); err != nil {
			t.Fatal(err)
		}
		switch c.ID {
		case "editor":
			if c.Category != "application" || input.Unsupported != "" || input.App != "text_editor" || input.Open != "Desktop/notes/note.txt" {
				t.Fatalf("editor input %+v", input)
			}
		case "browser":
			if c.Category != "browser" || input.Unsupported != "" || input.Page != "form.html" {
				t.Fatalf("browser input %+v", input)
			}
		case "unprovisioned":
			if !strings.Contains(input.Unsupported, "GIMP is unprovisioned") {
				t.Fatalf("missing app capability tag %+v", input)
			}
		case "unsafe":
			if input.Unsupported == "" {
				t.Fatal("accepted a host path")
			}
		}
	}
}
