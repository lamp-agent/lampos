//go:build !linux

package guestd

import (
	"io/fs"
	"os"
	"path/filepath"
)

// Native guest execution is Linux-only. Other systems host private mock
// workspaces without sandbox command processes racing their directory tree.
func safeReadFlags() int                                  { return 0 }
func secureGuestParents(string, bool) error               { return nil }
func secureState(dir string, execEnabled bool) error      { return nil }
func secureBundleRoot(dir string, native bool) error      { return nil }
func sealedBundleEntry(info fs.FileInfo) bool             { return false } // native execution is Linux-only
func syncDirectory(p string) error                        { return nil }
func assignWorkspaceFile(f *os.File, isolated bool) error { return nil }
func publishFile(name string, parent *os.Root, base string) error {
	return os.Rename(name, filepath.Join(parent.Name(), base))
}
func singleLink(i fs.FileInfo) bool  { return true }
func ownedSocket(i fs.FileInfo) bool { return false }
