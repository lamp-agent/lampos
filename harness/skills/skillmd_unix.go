//go:build unix

package skills

import (
	"os"

	"golang.org/x/sys/unix"
)

// Go 1.24 os.Root lacks Rename and Link. Resolve both names against the open directory.
func publishSkillMD(root *os.Root, staging string, overwrite bool) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	fd := int(dir.Fd())
	if overwrite {
		return unix.Renameat(fd, staging, fd, "SKILL.md")
	}
	return unix.Linkat(fd, staging, fd, "SKILL.md", 0)
}
