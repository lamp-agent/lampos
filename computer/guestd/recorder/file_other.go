//go:build !linux

package recorder

import "os"

// Non-Linux guests are private fixtures without unprivileged processes.
func privateFile(info os.FileInfo) bool { return info.Mode().IsRegular() }
