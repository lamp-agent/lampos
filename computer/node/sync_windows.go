//go:build windows

package node

// Windows does not expose POSIX directory fsync. The fence file is flushed before rename.
func syncDir(string) error { return nil }
