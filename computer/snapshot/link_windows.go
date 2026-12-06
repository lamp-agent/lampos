//go:build windows

package snapshot

import (
	"io/fs"
	"os"
	"syscall"
)

func singleLink(f *os.File, _ fs.FileInfo) bool {
	var info syscall.ByHandleFileInformation
	return syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info) == nil && info.NumberOfLinks == 1
}
