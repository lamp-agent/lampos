//go:build linux

package guestd

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

func safeReadFlags() int { return syscall.O_NONBLOCK | syscall.O_NOFOLLOW }
func ownedSocket(i fs.FileInfo) bool {
	st, ok := i.Sys().(*syscall.Stat_t)
	return ok && st.Uid == uint32(os.Geteuid())
}
func singleLink(i fs.FileInfo) bool {
	stat, ok := i.Sys().(*syscall.Stat_t)
	return ok && stat.Nlink == 1
}

func secureBundleRoot(dir string, native bool) error {
	if !native {
		return nil // Only a trusted fixture process can access the mock host store.
	}
	for p := dir; ; p = filepath.Dir(p) {
		i, err := os.Lstat(p)
		if err != nil {
			return err
		}
		st, ok := i.Sys().(*syscall.Stat_t)
		stickyParent := p != dir && i.Mode()&os.ModeSticky != 0
		if !ok || st.Uid != 0 || !i.IsDir() || i.Mode().Perm()&0022 != 0 && !stickyParent {
			return errors.New("guest skill directory requires a root-controlled path")
		}
		search := os.FileMode(0001)
		if st.Gid == 1000 {
			search = 0010
		}
		if i.Mode().Perm()&search == 0 {
			return errors.New("guest skill directory must be searchable by the sandbox user")
		}
		if p == filepath.Dir(p) {
			return nil
		}
	}
}

func sealedBundleEntry(info fs.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Uid == 0 && info.Mode().Perm() == 0555 && info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) == 0 &&
		(info.IsDir() || info.Mode().IsRegular() && st.Nlink == 1)
}
func secureState(dir string, execEnabled bool) error {
	st, err := os.Stat(dir)
	if err != nil {
		return err
	}
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !ok || sys.Uid != uint32(os.Geteuid()) || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return errors.New("guest state requires a private owner-only directory")
	}
	return secureGuestParents(dir, execEnabled)
}

// Guest-controlled processes must not be able to rename the root of either
// persistent tree while the daemon is opening it or resolving command cwd.
func secureGuestParents(dir string, isolated bool) error {
	if !isolated {
		return nil
	}
	for p := filepath.Dir(dir); ; p = filepath.Dir(p) {
		i, err := os.Lstat(p)
		if err != nil {
			return err
		}
		st, ok := i.Sys().(*syscall.Stat_t)
		if !ok || st.Uid != 0 || !i.IsDir() || i.Mode().Perm()&0022 != 0 && i.Mode()&os.ModeSticky == 0 {
			return errors.New("guest directory parent must be controlled by the daemon")
		}
		if p == filepath.Dir(p) {
			return nil
		}
	}
}
func assignWorkspaceFile(f *os.File, isolated bool) error {
	if isolated {
		return f.Chown(1000, 1000)
	}
	return nil
}
func syncDirectory(p string) error {
	d, err := os.Open(p)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func publishFile(name string, parent *os.Root, base string) error {
	d, err := parent.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	const atFDCWD = -100
	if err = syscall.Renameat(atFDCWD, name, int(d.Fd()), base); err != nil {
		return err
	}
	return d.Sync()
}
