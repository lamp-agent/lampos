//go:build windows

package workspace

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"golang.org/x/sys/windows"
)

// NTFS junctions do not require SeCreateSymbolicLinkPrivilege. Construct the
// mount-point reparse record on the test directory handle.
func createJunction(name, target string) error {
	if err := os.Mkdir(name, 0700); err != nil {
		return err
	}
	p, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return err
	}
	h, err := windows.CreateFile(p, windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(h)
	substitute, err := windows.UTF16FromString(`\??\` + target)
	if err != nil {
		return err
	}
	printName, err := windows.UTF16FromString(target)
	if err != nil {
		return err
	}
	// Byte offsets in the mount-point header count from the path buffer.
	buf := make([]byte, 16, 16+2*(len(substitute)+len(printName)))
	binary.LittleEndian.PutUint32(buf, windows.IO_REPARSE_TAG_MOUNT_POINT)
	binary.LittleEndian.PutUint16(buf[4:], uint16(cap(buf)-8))
	binary.LittleEndian.PutUint16(buf[10:], uint16(2*(len(substitute)-1)))
	binary.LittleEndian.PutUint16(buf[12:], uint16(2*len(substitute)))
	binary.LittleEndian.PutUint16(buf[14:], uint16(2*(len(printName)-1)))
	for _, name := range [][]uint16{substitute, printName} {
		for _, c := range name {
			buf = binary.LittleEndian.AppendUint16(buf, c)
		}
	}
	var returned uint32
	return windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &buf[0], uint32(len(buf)), nil, 0, &returned, nil)
}

func TestEdgeWorkspaceDeniesWindowsJunction(t *testing.T) {
	f := newFixture(t)
	dir := filepath.Dir(f.root)
	target := filepath.Join(dir, "outside")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "hidden"), []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := createJunction(filepath.Join(f.root, "junction"), target); err != nil {
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "junction/hidden")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("read escaped junction", err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.List, "junction")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("list escaped junction", err)
	}
	if err := f.w.EnableWrites(filepath.Join(dir, "shadow")); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{edge.Write, edge.Delete} {
		if _, err := f.w.Execute(t.Context(), f.sign(op, "junction/hidden")); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("mutation escaped junction", op, err)
		}
	}
}
