//go:build linux

package firecracker

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

// Opt-in, uses only fresh IDs under an operator-provided private root.
func TestFirecrackerKVM(t *testing.T) {
	testFirecrackerKVM(t, false)
}

func TestFirecrackerFilteredKVM(t *testing.T) {
	testFirecrackerKVM(t, true)
}

func testFirecrackerKVM(t *testing.T, filtered bool) {
	if os.Getenv("LAMP_TEST_FIRECRACKER") != "1" {
		t.Skip("set LAMP_TEST_FIRECRACKER=1 on an isolated KVM host")
	}
	base := os.Getenv("LAMP_FC_TEST_DIR")
	if err := trustedPath(base, true); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "j-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	key := make([]byte, 32)
	if _, err = rand.Read(key); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Binary: os.Getenv("LAMP_FC_BINARY"), Jailer: os.Getenv("LAMP_FC_JAILER"), Kernel: os.Getenv("LAMP_FC_KERNEL"), RootFS: os.Getenv("LAMP_FC_ROOTFS"), JailDir: dir, GuestKey: key}
	if base := os.Getenv("LAMP_FC_TEST_UID_BASE"); base != "" {
		cfg.UIDBase, err = strconv.Atoi(base)
		if err != nil || cfg.UIDBase < 65536 {
			t.Fatal("invalid fixture UID base")
		}
		cfg.UIDCount = 16
	}
	if filtered {
		cfg.AllowedOrigins = []string{"https://example.com"}
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(filepath.Join("/sys/fs/cgroup", d.parent)) })
	s := drivers.Spec{Owner: api.Scope{TenantID: "hardware", UserID: "fixture"}, SandboxID: "test", NodeID: "kvm-a", Generation: 1, Fence: 1, Security: security.Default()}
	if filtered {
		s.Security.EgressMode = security.EgressFiltered
	}
	s.Security.MemoryMB = 192
	s.Security.CPUMilli = 750
	s.Security.DiskQuotaMB = 32
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	destroy := func(s drivers.Spec) {
		// Cleanup must survive a failed assertion after a higher test fence.
		s.Fence = math.MaxUint64
		cl, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if e := d.Destroy(cl, s); e != nil {
			t.Errorf("destroy: %v", e)
		}
	}
	defer destroy(s)
	started := time.Now()
	if err = d.Boot(ctx, s, nil); err != nil {
		t.Fatalf("cold boot: %v", err)
	}
	coldDuration := time.Since(started)
	for key, value := range map[string]string{"memory.swap.max": "0", "cpu.max": "75000 100000", "memory.max": "335544320", "pids.max": "32"} {
		raw, err := os.ReadFile(filepath.Join(d.loc(s).cgroup, key))
		if err != nil || strings.TrimSpace(string(raw)) != value {
			t.Fatalf("VMM cgroup %s: %q, %v", key, raw, err)
		}
	}
	guest, err := d.client(d.loc(s), mustRecord(t, d, s))
	if err != nil {
		t.Fatal(err)
	}
	if err = guest.WriteFile(ctx, "sentinel.txt", strings.NewReader("cold/warm state")); err != nil {
		t.Fatal(err)
	}
	checkEgress := func(c *guestd.Client, key string) {
		t.Helper()
		if !filtered {
			return
		}
		const check = `import urllib.request, urllib.error
for url in ["http://example.org/", "http://10.1.2.3/", "http://169.254.169.254/"]:
    try: urllib.request.urlopen(url, timeout=4)
    except urllib.error.HTTPError as e: assert e.code == 403, e.code
    else: raise RuntimeError("unapproved destination")
with urllib.request.urlopen("https://example.com/", timeout=20) as r:
    assert r.status == 200 and b"Example Domain" in r.read(8192)
`
		var output bytes.Buffer
		job, err := c.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: key, Argv: []string{"python3", "-I", "-c", check}}, func(e guestd.Event) error { output.Write(e.Data); return nil })
		if err != nil || job.ExitCode == nil || *job.ExitCode != 0 {
			t.Fatal("filtered guest request", job, err, output.String())
		}
	}
	checkEgress(guest, "filtered-cold")
	probe := guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "verify-guest-limits", Argv: []string{"/bin/sh", "-ec", "id -u; cat /sys/fs/cgroup/lamp/pids.max /proc/self/cgroup; ls /sys/class/net; df -B1 --output=size /home/lamp | tail -1"}}
	var output, diagnostic bytes.Buffer
	receipt, err := guest.ExecCommand(ctx, probe, func(e guestd.Event) error {
		if e.Stream == "stdout" {
			output.Write(e.Data)
		} else if e.Stream == "stderr" {
			diagnostic.Write(e.Data)
		}
		return nil
	})
	if err != nil || receipt.ExitCode == nil || *receipt.ExitCode != 0 {
		t.Fatal("guest limits probe", err, receipt, output.String(), diagnostic.String())
	}
	lines := strings.Fields(output.String())
	if len(lines) != 5 || lines[0] != "1000" || lines[1] != "256" || lines[2] != "0::/lamp" || lines[3] != "lo" {
		t.Fatal("guest limits", lines)
	}
	var capacity int64
	if _, err = fmt.Sscan(lines[4], &capacity); err != nil || capacity <= 0 || capacity > 32<<20 {
		t.Fatal("workspace capacity", lines[4])
	}
	t.Logf("guest uid=%s pids.max=%s cgroup=%s interfaces=%s workspace filesystem bytes=%d", lines[0], lines[1], lines[2], lines[3], capacity)
	capture := wire.SnapshotRequest{Action: "capture", OperationID: "version-one", SessionID: probe.SessionID, AgentID: probe.AgentID, AgentVersion: probe.AgentVersion}
	const note = "sessions/desktop-test/version"
	if err := guest.WriteFile(ctx, note, strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	version, err := guest.WorkspaceSnapshot(ctx, capture)
	if err != nil {
		t.Fatal("capture on KVM", err)
	}
	if err := guest.WriteFile(ctx, note, strings.NewReader("second")); err != nil {
		t.Fatal(err)
	}
	capture.OperationID, capture.PreviousDigest = "safety", version.Digest
	safety, err := guest.WorkspaceSnapshot(ctx, capture)
	if err != nil {
		t.Fatal("capture safety", err)
	}
	rewind := wire.SnapshotRequest{Action: "restore", OperationID: "restore", SessionID: probe.SessionID, AgentID: probe.AgentID, AgentVersion: probe.AgentVersion, TargetDigest: version.Digest, SafetyDigest: safety.Digest}
	if _, err = guest.WorkspaceSnapshot(ctx, rewind); err != nil {
		t.Fatal("restore on KVM", err)
	}
	late := rewind
	late.OperationID = "abandoned-before-migration"
	fence := late
	fence.Action, fence.AbandonAction = "abandon", "restore"
	if got, err := guest.WorkspaceSnapshot(ctx, fence); err != nil || got.FenceOutcome != wire.SnapshotAbandoned {
		t.Fatal("portable operation fence", got, err)
	}
	guest.Close()
	if err = d.Pause(ctx, s); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if _, err = os.Stat(d.loc(s).cgroup); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("warm VMM still resident")
	}
	if _, err := os.Lstat(filepath.Join(d.loc(s).root, "run", egressSocket)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("paused VM retained egress listener", err)
	}
	if _, err = d.DialGuest(ctx, s); !errors.Is(err, api.ErrConflict) {
		t.Fatal("warm RPC admitted", err)
	}
	var archive bytes.Buffer
	if err = d.ExportWorkspace(ctx, s, &archive); err != nil {
		t.Fatal(err)
	}
	foreign := s
	foreign.Owner.UserID = "different-user"
	if err = d.Boot(ctx, foreign, bytes.NewReader(archive.Bytes())); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("restored a different user's disk", err)
	}
	d, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	} // recover retained metadata on a new adapter
	s.Fence++
	started = time.Now()
	if err = d.Resume(ctx, s); err != nil {
		t.Fatalf("warm load: %v", err)
	}
	warmDuration := time.Since(started)
	stale := s
	stale.Fence--
	if err = d.Pause(ctx, stale); !errors.Is(err, api.ErrConflict) {
		t.Fatal("old fence accepted", err)
	}
	verify := func(s drivers.Spec) {
		t.Helper()
		c, e := d.client(d.loc(s), mustRecord(t, d, s))
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		checkEgress(c, fmt.Sprintf("filtered-restored-%d", s.Generation))
		if _, err := c.WorkspaceSnapshot(ctx, late); !errors.Is(err, api.ErrConflict) {
			t.Fatal("restored VM accepted fenced workspace write", err)
		}
		fork := wire.SnapshotRequest{Action: "clone", OperationID: "fork", SessionID: "kvm-branch", SourceSessionID: probe.SessionID, AgentID: probe.AgentID, AgentVersion: probe.AgentVersion, TargetDigest: safety.Digest}
		if _, e := c.WorkspaceSnapshot(ctx, fork); e != nil {
			t.Fatal("fork across VM transition", e)
		}
		for path, want := range map[string]string{note: "first", "sessions/kvm-branch/version": "second"} {
			body, e := c.ReadFile(ctx, path)
			if e != nil {
				t.Fatal(e)
			}
			b, e := io.ReadAll(body)
			body.Close()
			if e != nil || string(b) != want {
				t.Fatalf("VM workspace %s: %q, %v", path, b, e)
			}
		}
		prior, e := c.AttachOrStartJob(ctx, probe)
		if e != nil || prior.ID != receipt.ID || prior.Status != receipt.Status {
			t.Fatal("guest job receipt lost across restore", prior, e)
		}
		r, e := c.ReadFile(ctx, "sentinel.txt")
		if e != nil {
			t.Fatal(e)
		}
		defer r.Close()
		b, e := io.ReadAll(r)
		if e != nil || string(b) != "cold/warm state" {
			t.Fatal(string(b), e)
		}
	}
	verify(s)
	if err = d.Destroy(ctx, s); err != nil {
		t.Fatal(err)
	}
	s.Generation++
	s.NodeID = "kvm-b"
	defer destroy(s)
	started = time.Now()
	if err = d.Boot(ctx, s, bytes.NewReader(archive.Bytes())); err != nil {
		t.Fatal("portable restore", err)
	}
	portableDuration := time.Since(started)
	verify(s)
	t.Logf("cold boot=%s, fresh-process warm load=%s, portable cold restore=%s (%d tar bytes)", coldDuration, warmDuration, portableDuration, archive.Len())
}
func mustRecord(t *testing.T, d *Driver, s drivers.Spec) instance {
	t.Helper()
	m, err := d.record(s)
	if err != nil {
		t.Fatal(fmt.Errorf("record: %w", err))
	}
	return m
}
