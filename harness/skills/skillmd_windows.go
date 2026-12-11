package skills

import (
	"io/fs"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Rename the staging file relative to the retained directory handle. This
// keeps the publish confined even if an ancestor is concurrently replaced.
func publishSkillMD(root *os.Root, staging string, overwrite bool) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	parent := windows.Handle(dir.Fd())
	name, err := windows.NewNTUnicodeString(staging)
	if err != nil {
		return err
	}
	attrs := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: name}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	var source windows.Handle
	var status windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(&source, windows.DELETE|windows.SYNCHRONIZE, &attrs, &status, nil, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_OPEN,
		windows.FILE_NON_DIRECTORY_FILE|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(source)
	// FILE_RENAME_INFORMATION with a fixed-size UTF-16 destination.
	info := struct {
		Replace byte
		Root    windows.Handle
		Length  uint32
		Name    [8]uint16
	}{Root: parent, Name: [8]uint16{'S', 'K', 'I', 'L', 'L', '.', 'm', 'd'}}
	info.Length = uint32(unsafe.Sizeof(info.Name))
	if overwrite {
		info.Replace = 1
	}
	err = windows.NtSetInformationFile(source, &status, (*byte)(unsafe.Pointer(&info)),
		uint32(unsafe.Offsetof(info.Name))+info.Length, windows.FileRenameInformation)
	if err == windows.STATUS_OBJECT_NAME_COLLISION {
		return fs.ErrExist
	}
	return err
}
