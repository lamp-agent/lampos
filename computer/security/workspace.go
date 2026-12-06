package security

import (
	"github.com/lamp-agent/lampos/api"
	"io/fs"
	"os"
)

// workspaceEntryAllowed restricts the paired workspace reader to real
// directories and regular files, including its pre-open metadata check.
func workspaceEntryAllowed(mode fs.FileMode, wantDirectory bool) bool {
	if wantDirectory {
		return mode.IsDir() && mode&fs.ModeSymlink == 0
	}
	return mode.IsRegular()
}

// GuestBaseEnvironment constructs a job's entire starting environment. The
// guest adds only its own approved proxy and job-specific variables afterwards.
func GuestBaseEnvironment() []string {
	return []string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/home/lamp", "LANG=C.UTF-8", "USER=lamp"}
}

// WorkspaceEntryInfo obtains metadata relative to the retained directory
// descriptor and rejects entries that are ineligible for the requested read.
func WorkspaceEntryInfo(root *os.Root, name string, directory bool) (fs.FileInfo, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !workspaceEntryAllowed(info.Mode(), directory) {
		return nil, api.ErrForbidden
	}
	return info, nil
}
