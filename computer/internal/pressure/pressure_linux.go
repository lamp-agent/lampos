package pressure

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func field(data []byte, name string) uint64 {
	for line := range strings.Lines(string(data)) {
		if tail, ok := strings.CutPrefix(line, name); ok {
			if fields := strings.Fields(tail); len(fields) > 0 {
				n, _ := strconv.ParseUint(fields[0], 10, 64)
				return n
			}
		}
	}
	return 0
}

func hostPressure() bool {
	info, err := os.ReadFile("/proc/meminfo")
	if err != nil || aboveWatermark(field(info, "MemTotal:"), field(info, "MemAvailable:")) {
		return true
	}
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return true
	}
	for line := range strings.Lines(string(data)) {
		path, ok := strings.CutPrefix(strings.TrimSpace(line), "0::/")
		if !ok {
			continue
		}
		// A controller constrained by a parent cgroup can be under pressure
		// even when the machine has ample free pages.
		for p := filepath.Clean("/" + path); ; p = filepath.Dir(p) {
			dir := filepath.Join("/sys/fs/cgroup", p)
			if cgroupPressure(dir) {
				return true
			}
			if p == "/" {
				break
			}
		}
	}
	return false
}

func cgroupPressure(dir string) bool {
	raw, err := os.ReadFile(filepath.Join(dir, "memory.max"))
	if err != nil || strings.TrimSpace(string(raw)) == "max" {
		return false
	}
	limit, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return true
	}
	current, err := os.ReadFile(filepath.Join(dir, "memory.current"))
	if err != nil {
		return true
	}
	used, err := strconv.ParseUint(strings.TrimSpace(string(current)), 10, 64)
	if err != nil {
		return true
	}
	// Reclaimable file cache should not suppress all speculation on busy nodes.
	stat, _ := os.ReadFile(filepath.Join(dir, "memory.stat"))
	used -= min(used, field(stat, "inactive_file "))
	return aboveWatermark(limit, limit-min(used, limit))
}
