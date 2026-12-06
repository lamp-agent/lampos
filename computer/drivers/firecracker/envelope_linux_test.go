//go:build linux

package firecracker

import (
	"testing"

	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
)

func TestJailerResourceEnvelope(t *testing.T) {
	env := security.Default()
	env.CPUMilli = 250
	env.MemoryMB = 256
	limits := cgroupLimits(instance{Spec: drivers.Spec{Security: env}})
	if limits["cpu.max"] != "25000 100000" || limits["memory.swap.max"] != "0" || limits["memory.max"] != "402653184" || limits["pids.max"] != "32" {
		t.Fatal(limits)
	}
}
