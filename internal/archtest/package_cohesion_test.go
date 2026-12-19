package archtest

import (
	"maps"
	"path/filepath"
	"slices"
	"testing"
)

// Count files across build targets so platform-specific implementations cannot
// silently increase a package's responsibilities on a different CI worker.
func TestPackageCohesionBudgets(t *testing.T) {
	const defaultBudget = 45
	budgets := map[string]int{
		"gateway":                 110,
		"harness/engine":          62,
		"harness/store":           15,
		"harness/store/contracts": 30,
		"harness/store/memstore":  40,
		"harness/store/pgstore":   40,
	}
	counts := make(map[string]int)
	err := walkGoFiles(t, filepath.Join("..", ".."), func(_, pkg string, test bool) error {
		if !test {
			counts[pkg]++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range slices.Sorted(maps.Keys(counts)) {
		maxFiles, ok := budgets[pkg]
		if !ok {
			maxFiles = defaultBudget
		}
		if n := counts[pkg]; n > maxFiles {
			t.Errorf("%s has %d non-test Go files (limit %d), extract a cohesive package", pkg, n, maxFiles)
		}
	}
	t.Logf("checked %d production packages, gateway has %d/%d non-test Go files", len(counts), counts["gateway"], budgets["gateway"])
}
