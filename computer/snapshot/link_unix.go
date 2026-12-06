//go:build unix

package snapshot

import (
	"io/fs"
	"os"
	"syscall"
)

func singleLink(_ *os.File, info fs.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Nlink == 1
}
