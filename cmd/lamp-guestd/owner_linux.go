//go:build linux

package main

import (
	"io/fs"
	"syscall"
)

func rootOwned(i fs.FileInfo) bool { st, ok := i.Sys().(*syscall.Stat_t); return ok && st.Uid == 0 }
