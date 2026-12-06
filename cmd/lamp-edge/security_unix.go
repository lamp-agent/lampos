//go:build !windows

package main

import (
	"errors"
	"os"
	"syscall"
)

func makePrivateDir(path string) error { return os.Mkdir(path, 0700) }
func lockProfileFile(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return errProfileBusy
	}
	return err
}
func makePrivateFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
func validatePrivate(path string, dir bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	return validatePrivateInfo(info, dir)
}
func openPrivateReader(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
}
func verifyPrivateDescriptor(_ *os.File, info os.FileInfo) error {
	return validatePrivateInfo(info, false)
}
func validatePrivateInfo(info os.FileInfo, dir bool) error {
	owner, ok := info.Sys().(*syscall.Stat_t)
	want := os.FileMode(0600)
	if dir {
		want = 0700
	}
	if !ok || owner.Uid != uint32(os.Geteuid()) || info.Mode().Perm() != want || dir != info.IsDir() || !dir && !info.Mode().IsRegular() {
		return errors.New("edge credential state must be owner-only with mode 0700 for directories and 0600 for files")
	}
	return nil
}

// Link publishes a fully synced file without replacing an earlier receipt.
// Syncing its parent makes the new directory entry durable before effects.
func publishPrivateFile(dir, tmp, dest string) error {
	if err := os.Link(tmp, dest); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
