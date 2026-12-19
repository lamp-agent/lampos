package archtest

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Measure total non-empty, non-test Go source lines across all build targets so
// monolith regrowth is prevented without penalizing small single-purpose files.
func TestPackageCohesionBudgets(t *testing.T) {
	const defaultBudget = 7500
	budgets := map[string]int{
		"gateway":                 26000,
		"harness/engine":          16000,
		"harness/store":           1500,
		"harness/store/contracts": 3500,
		"harness/store/memstore":  7000,
		"harness/store/pgstore":   7000,
	}
	root := filepath.Join("..", "..")
	loc := make(map[string]int)
	err := walkGoFiles(t, root, func(path, pkg string, test bool) error {
		if test {
			return nil
		}
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path)))
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.TrimSpace(line) != "" {
				loc[pkg]++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range slices.Sorted(maps.Keys(loc)) {
		maxLOC, ok := budgets[pkg]
		if !ok {
			maxLOC = defaultBudget
		}
		if n := loc[pkg]; n > maxLOC {
			t.Errorf("%s has %d non-test Go LOC (limit %d), extract a cohesive package", pkg, n, maxLOC)
		}
	}
	t.Logf("checked %d production packages, gateway has %d/%d non-test Go LOC", len(loc), loc["gateway"], budgets["gateway"])
}
