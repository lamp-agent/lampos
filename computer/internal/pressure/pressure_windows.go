package pressure

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

var globalMemoryStatus = windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

func hostPressure() bool {
	var mem struct {
		Length, Load                                                                                                         uint32
		TotalPhys, AvailablePhys, TotalPageFile, AvailablePageFile, TotalVirtual, AvailableVirtual, AvailableExtendedVirtual uint64
	}
	mem.Length = uint32(unsafe.Sizeof(mem))
	ok, _, _ := globalMemoryStatus.Call(uintptr(unsafe.Pointer(&mem)))
	return ok == 0 || aboveWatermark(mem.TotalPhys, mem.AvailablePhys)
}
