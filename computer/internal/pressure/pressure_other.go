//go:build !linux && !darwin && !windows

package pressure

func hostPressure() bool { return true }
