//go:build windows

package cluster

import (
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

var nodeMemoryStatus = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

func measureHost(path string) (hostCapacity, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return hostCapacity{}, err
	}
	var available, total uint64
	if err := windows.GetDiskFreeSpaceEx(name, &available, &total, nil); err != nil {
		return hostCapacity{}, err
	}
	var mem struct {
		Length, Load                                                                                                         uint32
		TotalPhys, AvailablePhys, TotalPageFile, AvailablePageFile, TotalVirtual, AvailableVirtual, AvailableExtendedVirtual uint64
	}
	mem.Length = uint32(unsafe.Sizeof(mem))
	if r, _, err := nodeMemoryStatus.Call(uintptr(unsafe.Pointer(&mem))); r == 0 {
		return hostCapacity{}, err
	}
	return hostCapacity{cpu: int64(runtime.NumCPU()) * 1000, memory: scaledBytes(mem.TotalPhys, 1), disk: scaledBytes(total, 1), freeDisk: scaledBytes(available, 1)}, nil
}
