//go:build !linux

package guestd

import (
	"os"

	"github.com/lamp-agent/lampos/api"
)

// Non-Linux guests are private fixtures; native process execution is Linux-only.
func openWorkspaceDir(name string) (*os.File, error) {
	st, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return nil, api.ErrForbidden
	}
	return os.Open(name)
}
func pinnedDirPath(dir *os.File) string                               { return dir.Name() }
func protectWorkspaceDir(*os.File, int, int, os.FileMode, bool) error { return nil }
