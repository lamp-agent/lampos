//go:build !windows

package skillbundle

import "os"

func installNew(tmp, dst string) error { return os.Link(tmp, dst) }
func sharingConflict(error) bool       { return false }
