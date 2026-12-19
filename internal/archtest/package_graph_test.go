package archtest

import (
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var updateGraph = flag.Bool("update-package-graph", false, "refresh the repository's architecture package inventory")

func reachable(graph map[string]map[string]bool, start string) map[string]bool {
	seen := map[string]bool{}
	var visit func(string)
	visit = func(pkg string) {
		if seen[pkg] {
			return
		}
		seen[pkg] = true
		for dep := range graph[pkg] {
			visit(dep)
		}
	}
	visit(start)
	return seen
}

// Compute the inventory from the exact all-platform imports used by the
// boundary and cycle checks. A test importing a service does not wire it into
// a deployment. Only deployment tools and the named test helpers have separate roots.
func checkPackageGraph(t *testing.T, root string, graph map[string]map[string]bool, tests map[string]bool, testImports []testImport) {
	t.Helper()
	var report strings.Builder
	report.WriteString("# lamp package dependency graph\n\n")
	report.WriteString("This inventory uses all Go source files in the module, including platform-specific and build-tagged files. Each production edge joins two local packages. Standard-library and third-party imports are outside this table. The test coverage column records the presence of Go test sources in that directory.\n\n")
	report.WriteString("Regenerate with `go test -count=1 -run '^TestPackageBoundaries$' ./internal/archtest -args -update-package-graph`. The same test checks the committed inventory on an ordinary run.\n\n")
	report.WriteString("## Deployment commands\n\nThe closure includes the entry point itself and the union of dependencies across supported targets.\n\n| Command | Direct local dependencies | Reachable local packages |\n| --- | ---: | ---: |\n")
	used := map[string]bool{}
	for _, cmd := range slices.Sorted(maps.Keys(commands)) {
		pkg := "cmd/" + cmd
		deps := reachable(graph, pkg)
		if cmd != "lamp-eval" && deps["internal/evalhost"] {
			t.Errorf("%s: offline eval drivers belong only in lamp-eval", pkg)
		}
		maps.Copy(used, deps)
		fmt.Fprintf(&report, "| `%s` | %d | %d |\n", cmd, len(graph[pkg]), len(deps))
	}
	fmt.Fprintf(&report, "\nThe %d deployment commands collectively reach %d production package directories.\n", len(commands), len(used))
	report.WriteString("\n## Standalone tools and test support\n\n")
	for _, pkg := range slices.Sorted(maps.Keys(toolImports)) {
		if !standaloneTool(pkg) {
			continue
		}
		if used[pkg] || graph[pkg] == nil {
			t.Errorf("%s: standalone tool is missing or has entered a service binary", pkg)
		}
		fmt.Fprintf(&report, "- `%s`\n", pkg)
		maps.Copy(used, reachable(graph, pkg))
	}
	for _, fixture := range []string{"internal/streamtest", storeFixture} {
		if used[fixture] || !slices.ContainsFunc(testImports, func(i testImport) bool { return i.other == fixture }) {
			t.Errorf("%s must have a test consumer and stay outside deployment and tooling closures", fixture)
		}
		fmt.Fprintf(&report, "\nThe test-only fixture `%s` is consumed by package tests.\n", fixture)
		maps.Copy(used, reachable(graph, fixture))
	}
	for pkg := range graph {
		if !used[pkg] {
			t.Errorf("%s: production code is unreachable from deployment commands, supported tools and test support", pkg)
		}
	}
	var onlyTests []string
	for _, pkg := range slices.Sorted(maps.Keys(tests)) {
		if graph[pkg] == nil {
			onlyTests = append(onlyTests, "`"+pkg+"`")
		}
	}
	fmt.Fprintf(&report, "\n## Test-only package directories\n\n%s.\n", strings.Join(onlyTests, ", "))
	totalEdges := 0
	for _, deps := range graph {
		totalEdges += len(deps)
	}
	fmt.Fprintf(&report, "\n## Direct production edges\n\n%d production packages and %d distinct internal edges. A dash denotes an empty dependency set.\n\n", len(graph), totalEdges)
	report.WriteString("| Package | Go tests | Direct local imports |\n| --- | --- | --- |\n")
	for _, pkg := range slices.Sorted(maps.Keys(graph)) {
		var deps []string
		for _, dep := range slices.Sorted(maps.Keys(graph[pkg])) {
			deps = append(deps, "`"+dep+"`")
		}
		imports := strings.Join(deps, ", ")
		if imports == "" {
			imports = "—"
		}
		hasTests := "no"
		if tests[pkg] {
			hasTests = "yes"
		}
		fmt.Fprintf(&report, "| `%s` | %s | %s |\n", pkg, hasTests, imports)
	}
	path := filepath.Join(root, "docs", "ARCHITECTURE_PACKAGE_GRAPH.md")
	if *updateGraph {
		if t.Failed() {
			t.Fatal("fix architectural violations before refreshing the inventory")
		}
		if err := os.WriteFile(path, []byte(report.String()), 0644); err != nil {
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.ReplaceAll(string(got), "\r\n", "\n") != report.String() {
		t.Error("package graph changed; review the edges and regenerate docs/ARCHITECTURE_PACKAGE_GRAPH.md with -args -update-package-graph")
	}
}
