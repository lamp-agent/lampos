package shadow

import (
	"errors"
	"io/fs"
	"os"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

func readFlags() int { return 0 }

// Go reports a writable Windows file as 0666. Its ACL comes from its parent.
const newFileMode = 0666

func singleLink(f *os.File, _ fs.FileInfo) bool {
	var st windows.ByHandleFileInformation
	return windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &st) == nil && st.NumberOfLinks == 1 && st.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0
}
func setTime(f *os.File, t time.Time) error {
	ft := windows.NsecToFiletime(t.UnixNano())
	return windows.SetFileTime(windows.Handle(f.Fd()), nil, nil, &ft)
}
func tryLock(f *os.File) (bool, error) {
	var ov windows.Overlapped
	e := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ov)
	if errors.Is(e, windows.ERROR_LOCK_VIOLATION) {
		return false, nil
	}
	return e == nil, e
}

func mutableHandle(d windows.Handle, name string, kind uint32) (windows.Handle, error) {
	src, e := windows.NewNTUnicodeString(name)
	if e != nil {
		return 0, e
	}
	oa := windows.OBJECT_ATTRIBUTES{RootDirectory: d, ObjectName: src, Attributes: windows.OBJ_CASE_INSENSITIVE}
	oa.Length = uint32(unsafe.Sizeof(oa))
	var handle windows.Handle
	var ioStatus windows.IO_STATUS_BLOCK
	e = windows.NtCreateFile(&handle, windows.DELETE|windows.SYNCHRONIZE, &oa, &ioStatus, nil, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_OPEN, kind|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	return handle, e
}
func renameIn(root *os.Root, old, new string, directory bool) error {
	parent, e := root.Open(".")
	if e != nil {
		return e
	}
	defer parent.Close()
	d := windows.Handle(parent.Fd())
	kind := uint32(windows.FILE_NON_DIRECTORY_FILE)
	if directory {
		kind = windows.FILE_DIRECTORY_FILE
	}
	handle, e := mutableHandle(d, old, kind)
	if e != nil {
		return e
	}
	defer windows.CloseHandle(handle)
	type renameInfo struct {
		Replace uint32
		Root    windows.Handle
		Length  uint32
		Name    [1]uint16
	}
	dest, e := windows.UTF16FromString(new)
	if e != nil {
		return e
	}
	dest = dest[:len(dest)-1]
	size := int(unsafe.Offsetof(renameInfo{}.Name)) + len(dest)*2
	buf := make([]byte, max(size, int(unsafe.Sizeof(renameInfo{}))))
	r := (*renameInfo)(unsafe.Pointer(&buf[0]))
	if !directory {
		// Existing readers keep their snapshot of the old file. New opens
		// see the fully written replacement, matching POSIX rename.
		r.Replace = windows.FILE_RENAME_REPLACE_IF_EXISTS | windows.FILE_RENAME_POSIX_SEMANTICS | windows.FILE_RENAME_IGNORE_READONLY_ATTRIBUTE
	}
	r.Root = d
	r.Length = uint32(len(dest) * 2)
	copy(unsafe.Slice(&r.Name[0], len(dest)), dest)
	var ioStatus windows.IO_STATUS_BLOCK
	const fileRenameInformationEx = 65
	return windows.NtSetInformationFile(handle, &ioStatus, &buf[0], uint32(size), fileRenameInformationEx)
}
func removeIn(root *os.Root, name string, directory bool) error {
	parent, e := root.Open(".")
	if e != nil {
		return e
	}
	defer parent.Close()
	kind := uint32(windows.FILE_NON_DIRECTORY_FILE)
	if directory {
		kind = windows.FILE_DIRECTORY_FILE
	}
	h, e := mutableHandle(windows.Handle(parent.Fd()), name, kind)
	if e != nil {
		return e
	}
	defer windows.CloseHandle(h)
	var status windows.IO_STATUS_BLOCK
	flags := uint32(windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE | windows.FILE_DISPOSITION_POSIX_SEMANTICS)
	return windows.NtSetInformationFile(h, &status, (*byte)(unsafe.Pointer(&flags)), uint32(unsafe.Sizeof(flags)), windows.FileDispositionInformationEx)
}

// NTFS journals namespace changes. File data is flushed before the handle-relative rename.
func syncDirectory(*os.Root) error { return nil }
