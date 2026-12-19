package agenteval

import (
	"context"
	"errors"
	"golang.org/x/sys/windows"
	"os"
	"os/exec"
	"path/filepath"
)

func createEvaluationPolicyAlias(ctx context.Context, dir string) (string, bool, error) {
	err := os.Symlink("note", filepath.Join(dir, "alias"))
	if !errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
		return "note", false, err
	}
	// A directory junction exercises the workspace's actual linked-entry
	// policy on NTFS with ordinary user privileges. Both names and every
	// argument are fixed. The working directory is a private local fixture.
	if err := os.Mkdir(filepath.Join(dir, "folder"), 0700); err != nil {
		return "", false, err
	}
	system, err := windows.GetSystemDirectory()
	if err != nil {
		return "", false, err
	}
	cmd := exec.CommandContext(ctx, filepath.Join(system, "cmd.exe"), "/d", "/c", "mklink", "/j", "alias", "folder")
	cmd.Dir = dir
	return "folder", true, cmd.Run()
}
