//go:build windows

package workspace

import (
	"io/fs"
	"os"
	"syscall"
)

func readFlags() int { return 0 }
func singleLink(f *os.File, _ fs.FileInfo) bool {
	var st syscall.ByHandleFileInformation
	return syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &st) == nil && st.NumberOfLinks == 1 && st.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT == 0
}
