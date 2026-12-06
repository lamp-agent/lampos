package shadow

import (
	"golang.org/x/sys/unix"
	"os"
	"time"
	"unsafe"
)

func setTime(f *os.File, t time.Time) error {
	// Darwin fsetattrlist applies nanosecond mtime to the open file descriptor.
	attrs := unix.Attrlist{Bitmapcount: 5, Commonattr: 0x400}
	ts := unix.NsecToTimespec(t.UnixNano())
	_, _, errno := unix.Syscall6(unix.SYS_FSETATTRLIST, f.Fd(), uintptr(unsafe.Pointer(&attrs)), uintptr(unsafe.Pointer(&ts)), unsafe.Sizeof(ts), 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}
