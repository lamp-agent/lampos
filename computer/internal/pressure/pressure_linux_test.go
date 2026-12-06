package pressure

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCgroupPressureExcludesReclaimablePages(t *testing.T) {
	dir := t.TempDir()
	put := func(name, value string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	put("memory.max", "1000\n")
	put("memory.current", "910\n")
	put("memory.stat", "active_file 99\ninactive_file 110\n")
	if cgroupPressure(dir) {
		t.Fatal("reclaimable pages caused shedding")
	}
	put("memory.current", "911\n")
	if !cgroupPressure(dir) {
		t.Fatal("memory pressure above 80% did not shed")
	}
	put("memory.max", "max\n")
	if cgroupPressure(dir) {
		t.Fatal("unbounded cgroup imposed a limit")
	}
}
