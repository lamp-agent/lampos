//go:build darwin

package cluster

import (
	"runtime"

	"golang.org/x/sys/unix"
)

func measureHost(path string) (hostCapacity, error) {
	mem, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return hostCapacity{}, err
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return hostCapacity{}, err
	}
	return hostCapacity{cpu: int64(runtime.NumCPU()) * 1000, memory: scaledBytes(mem, 1), disk: scaledBytes(fs.Blocks, uint64(fs.Bsize)), freeDisk: scaledBytes(fs.Bavail, uint64(fs.Bsize))}, nil
}
