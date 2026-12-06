package security

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// The optional image must contain Python 3. Limit the worker to a single
// short-lived, network-isolated container and 20 short sleeps. Read the live
// kernel limits and require EAGAIN/ENOSPC at the configured ceilings.
func TestDockerKernelEnforcesLimits(t *testing.T) {
	image := os.Getenv("LAMP_SECURITY_TEST_IMAGE")
	if image == "" {
		t.Skip("set LAMP_SECURITY_TEST_IMAGE to a local Linux image with Python 3")
	}
	if strings.HasPrefix(image, "-") {
		t.Fatal("invalid image")
	}
	s, _ := (SandboxSecuritySpec{PIDsMax: 16, CPUMilli: 250, MemoryMB: 96, DiskQuotaMB: 1}).Normalize()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const probe = `
import errno,json,os,pathlib,subprocess
c=pathlib.Path('/sys/fs/cgroup')
children=[]
try:
    limited=False
    for unused in range(20):
        try: children.append(subprocess.Popen(['sleep','10']))
        except OSError as e:
            if e.errno!=errno.EAGAIN: raise
            limited=True
            break
    full=False
    try:
        with open('/work/sample','wb',buffering=0) as f:
            for unused in range(32): f.write(b'x'*65536)
    except OSError as e:
        if e.errno!=errno.ENOSPC: raise
        full=True
    print(json.dumps(dict(pids=(c/'pids.max').read_text().strip(),cpu=(c/'cpu.max').read_text().strip(),memory=(c/'memory.max').read_text().strip(),swap=(c/'memory.swap.max').read_text().strip(),interfaces=sorted(os.listdir('/sys/class/net')),limited=limited,full=full)))
finally:
    for proc in children: proc.terminate()
    for proc in children: proc.wait()
`
	memory := fmt.Sprintf("%dm", s.MemoryMB)
	workspace := fmt.Sprintf("/work:rw,nodev,nosuid,size=%dm,mode=0700,uid=1000,gid=1000", s.DiskQuotaMB)
	args := []string{"run", "--rm", "--pull", "never", "--network", s.EgressMode, "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "1000:1000", "--pids-limit", fmt.Sprint(s.PIDsMax), "--cpus", fmt.Sprintf("%.3f", float64(s.CPUMilli)/1000), "--memory", memory, "--memory-swap", memory, "--tmpfs", workspace, "--entrypoint", "python3", image, "-I", "-c", probe}
	raw, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %s", err, raw)
	}
	var got struct {
		Pids, CPU, Memory, Swap string
		Interfaces              []string
		Limited, Full           bool
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%v: %s", err, raw)
	}
	if !got.Limited || !got.Full || got.Pids != "16" || got.CPU != "25000 100000" || got.Memory != "100663296" || got.Swap != "0" || len(got.Interfaces) != 1 || got.Interfaces[0] != "lo" {
		t.Fatalf("unexpected kernel enforcement: %s", raw)
	}
	t.Logf("live Linux kernel enforcement: %s", raw)
}
