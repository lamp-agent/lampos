//go:build linux

package guestd

import (
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

func openWorkspaceDir(name string) (*os.File, error) {
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open workspace directory", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

func pinnedDirPath(dir *os.File) string {
	return "/proc/self/fd/" + strconv.FormatUint(uint64(dir.Fd()), 10)
}

// The guest can create top-level files. Sticky ownership reserves the
// daemon-owned sessions directory while leaving its user-owned contents usable.
func protectWorkspaceDir(dir *os.File, uid, gid int, mode os.FileMode, isolated bool) error {
	if isolated {
		if err := dir.Chown(uid, gid); err != nil {
			return err
		}
		return dir.Chmod(mode)
	}
	return nil
}
