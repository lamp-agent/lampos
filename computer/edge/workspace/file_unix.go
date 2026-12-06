//go:build unix

package workspace

import (
	"io/fs"
	"os"
	"syscall"
)

func readFlags() int { return syscall.O_NONBLOCK | syscall.O_NOFOLLOW }
func singleLink(_ *os.File, info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Nlink == 1
}
