package archtest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The guest and MCP builder stages intentionally copy only the packages
// required by their entry points. A host build cannot detect a missing COPY.
func checkImageImports(t *testing.T, root string, graph map[string]map[string]bool) {
	t.Helper()
	for image, roots := range map[string][]string{
		"desktop":         {"cmd/lamp-guestd"},
		"ubuntu-desktop":  {"cmd/lamp-guestd", "cmd/lamp-guest-relay"},
		"headless-worker": {"cmd/lamp-guestd", "cmd/lamp-guest-relay"},
		"mcp-worker":      {"cmd/lamp-mcp-worker"},
	} {
		data, err := os.ReadFile(filepath.Join(root, "computer", "images", image, "Dockerfile"))
		if err != nil {
			t.Fatal(err)
		}
		var copied []string
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 0 {
				continue
			}
			if fields[0] == "RUN" {
				break
			}
			if len(fields) == 3 && fields[0] == "COPY" && fields[1] == fields[2] {
				copied = append(copied, strings.TrimSuffix(fields[1], "/"))
			}
		}
		seen := map[string]bool{}
		var walk func(string)
		walk = func(pkg string) {
			if seen[pkg] {
				return
			}
			seen[pkg] = true
			if !slices.ContainsFunc(copied, func(parent string) bool { return within(pkg, parent) }) {
				t.Errorf("%s builder missing COPY for %s", image, pkg)
			}
			for dep := range graph[pkg] {
				walk(dep)
			}
		}
		for _, pkg := range roots {
			walk(pkg)
		}
	}
}
