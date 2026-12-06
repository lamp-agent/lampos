package skillbundle

import (
	"errors"
	"os"
	"strings"
	"syscall"
)

// MoveFile refuses existing destinations. Unlike linking and unlinking a
// temporary name, a successful move never has to remove an alias while a
// reader holds a Windows handle that did not grant delete sharing.
func installNew(tmp, dst string) error {
	from, err := bundlePath(tmp)
	if err != nil {
		return err
	}
	to, err := bundlePath(dst)
	if err != nil {
		return err
	}
	if err := syscall.MoveFile(from, to); err != nil {
		return &os.LinkError{Op: "publish", Old: tmp, New: dst, Err: err}
	}
	return nil
}

// Directory resolves absolute paths at construction. Preserve existing
// device paths and use extended-length drive/UNC paths for the Win32 API.
func bundlePath(name string) (*uint16, error) {
	switch {
	case strings.HasPrefix(name, `\\?\`), strings.HasPrefix(name, `\\.\`):
	case strings.HasPrefix(name, `\\`):
		name = `\\?\UNC\` + name[2:]
	default:
		name = `\\?\` + name
	}
	return syscall.UTF16PtrFromString(name)
}

func sharingConflict(err error) bool {
	const sharingViolation = syscall.Errno(32)
	const lockViolation = syscall.Errno(33)
	return errors.Is(err, syscall.ERROR_ACCESS_DENIED) || errors.Is(err, sharingViolation) || errors.Is(err, lockViolation)
}
