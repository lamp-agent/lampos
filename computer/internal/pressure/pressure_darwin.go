package pressure

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// vm_stat exposes Mach's host page counters without requiring a cgo build.
func hostPressure() bool {
	total, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/vm_stat")
	cmd.Env = []string{"LC_ALL=C"}
	data, err := cmd.Output()
	if err != nil {
		return true
	}
	var available uint64
	for line := range strings.Lines(string(data)) {
		key, raw, _ := strings.Cut(line, ":")
		if key == "Pages free" || key == "Pages inactive" {
			n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(raw), "."), 10, 64)
			if err != nil {
				return true
			}
			available += n
		}
	}
	return aboveWatermark(total, available*uint64(os.Getpagesize()))
}
