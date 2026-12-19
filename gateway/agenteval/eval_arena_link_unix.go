//go:build !windows

package agenteval

import (
	"context"
	"os"
	"path/filepath"
)

func createEvaluationPolicyAlias(_ context.Context, dir string) (string, bool, error) {
	return "note", false, os.Symlink("note", filepath.Join(dir, "alias"))
}
