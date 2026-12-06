//go:build linux

package guestd

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// Freeze only the dedicated Firecracker workspace drive. In particular an
// opt-in on a developer host must never freeze the root filesystem.
func (s *Server) freezeFS(freeze bool) error {
	if os.Getenv("LAMP_GUEST_FS_FREEZE") != "1" {
		return nil
	}
	if s.cfg.Workspace != "/home/lamp/workspace" || s.cfg.StateDir != "/home/lamp/.lamp-state" {
		return fmt.Errorf("unexpected guest volume layout")
	}
	fd, err := unix.Open("/home/lamp", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var home, root, disk, work, state unix.Stat_t
	var fs unix.Statfs_t
	if err = unix.Fstat(fd, &home); err != nil {
		return err
	}
	if err = unix.Fstatfs(fd, &fs); err != nil {
		return err
	}
	for _, entry := range []struct {
		path string
		st   *unix.Stat_t
	}{{"/", &root}, {"/dev/vdb", &disk}, {s.cfg.Workspace, &work}, {s.cfg.StateDir, &state}} {
		if err = unix.Lstat(entry.path, entry.st); err != nil {
			return err
		}
	}
	if fs.Type != unix.EXT4_SUPER_MAGIC || home.Dev == root.Dev || disk.Mode&unix.S_IFMT != unix.S_IFBLK || disk.Rdev != home.Dev || work.Dev != home.Dev || state.Dev != home.Dev || work.Mode&unix.S_IFMT != unix.S_IFDIR || state.Mode&unix.S_IFMT != unix.S_IFDIR {
		return fmt.Errorf("dedicated guest ext4 workspace required")
	}
	// linux/fs.h: _IOWR('X', 119/120, int).
	cmd := uint(0xc0045877)
	if !freeze {
		cmd = 0xc0045878
	}
	return unix.IoctlSetInt(fd, cmd, 0)
}
