//go:build linux

package cluster

import (
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func measureHost(path string) (hostCapacity, error) {
	var fileSystem unix.Statfs_t
	if err := unix.Statfs(path, &fileSystem); err != nil {
		return hostCapacity{}, err
	}
	var mem unix.Sysinfo_t
	if err := unix.Sysinfo(&mem); err != nil {
		return hostCapacity{}, err
	}
	cpus := runtime.NumCPU()
	var affinity unix.CPUSet
	if unix.SchedGetaffinity(0, &affinity) == nil && affinity.Count() > 0 {
		cpus = min(cpus, affinity.Count())
	}
	h := hostCapacity{cpu: int64(cpus) * 1000, memory: scaledBytes(uint64(mem.Totalram), uint64(mem.Unit)), disk: scaledBytes(fileSystem.Blocks, uint64(fileSystem.Bsize)), freeDisk: scaledBytes(fileSystem.Bavail, uint64(fileSystem.Bsize))}
	// A containerized node must not advertise the host's entire allocation.
	// Check the current cgroup and its ancestors, including namespace root.
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return hostCapacity{}, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		rel, ok := strings.CutPrefix(line, "0::/")
		if !ok {
			continue
		}
		for p := filepath.Clean("/" + rel); ; p = filepath.Dir(p) {
			dir := filepath.Join("/sys/fs/cgroup", p)
			if limit, err := os.ReadFile(filepath.Join(dir, "memory.max")); err == nil {
				if n, err := strconv.ParseInt(strings.TrimSpace(string(limit)), 10, 64); err == nil && n > 0 {
					h.memory = min(h.memory, n)
				}
			}
			if limit, err := os.ReadFile(filepath.Join(dir, "cpu.max")); err == nil {
				fields := strings.Fields(string(limit))
				if len(fields) == 2 {
					q, eq := strconv.ParseInt(fields[0], 10, 64)
					period, ep := strconv.ParseInt(fields[1], 10, 64)
					if eq == nil && ep == nil && q > 0 && period > 0 {
						h.cpu = int64(math.Min(float64(h.cpu), float64(q)/float64(period)*1000))
					}
				}
			}
			if p == "/" {
				break
			}
		}
	}
	return h, nil
}
