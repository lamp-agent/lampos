//go:build unix

package shadow

import (
	"errors"
	"io/fs"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func readFlags() int { return syscall.O_NOFOLLOW | syscall.O_NONBLOCK }

const newFileMode = 0600

func singleLink(_ *os.File, st fs.FileInfo) bool {
	s, ok := st.Sys().(*syscall.Stat_t)
	return ok && s.Nlink == 1
}
func renameIn(root *os.Root, old, new string, _ bool) error {
	dir, e := root.Open(".")
	if e != nil {
		return e
	}
	defer dir.Close()
	if e = unix.Renameat(int(dir.Fd()), old, int(dir.Fd()), new); e != nil {
		return e
	}
	return dir.Sync()
}
func tryLock(f *os.File) (bool, error) {
	e := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(e, unix.EWOULDBLOCK) {
		return false, nil
	}
	return e == nil, e
}

func removeIn(root *os.Root, name string, directory bool) error {
	fd, err := root.Open(".")
	if err != nil {
		return err
	}
	defer fd.Close()
	flags := 0
	if directory {
		flags = unix.AT_REMOVEDIR
	}
	if err = unix.Unlinkat(int(fd.Fd()), name, flags); err != nil {
		return err
	}
	return fd.Sync()
}
func syncDirectory(root *os.Root) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
