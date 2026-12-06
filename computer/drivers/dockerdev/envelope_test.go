package dockerdev

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/pkg/admission"
)

// The fixture needs a local image built with the current relay and initializer.
// All requests are denied locally. No upstream network service is required.
func TestDockerManagedResourceEnvelope(t *testing.T) {
	image := os.Getenv("LAMP_TEST_ENVELOPE_IMAGE")
	if image == "" {
		t.Skip("set LAMP_TEST_ENVELOPE_IMAGE to a local guest image")
	}
	config := Config{Image: image, GuestKey: bytes.Repeat([]byte{1}, 32), AllowedOrigins: []string{"http://example.com", "https://example.com"}}
	d, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	profile := security.Default()
	profile.BlockedEgressPorts, _ = admission.NewPortSet(80)
	profile.EgressMode = security.EgressFiltered
	profile.MaxEgressBps = 640000
	profile.DiskQuotaMB = 8
	profile.CPUMilli = 500
	profile.MemoryMB = 384
	profile, err = profile.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	s := drivers.Spec{Owner: api.Scope{TenantID: "envelope-test", UserID: rand.Text()}, SandboxID: "personal", NodeID: "one", Generation: 1, Fence: 1, Security: profile}
	t.Cleanup(func() {
		cl, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if e := d.Destroy(cl, s); e != nil {
			t.Error(e)
		}
	})
	if err = d.Boot(ctx, s, nil); err != nil {
		t.Fatal(err)
	}
	guard, err := d.checked(ctx, s, "egress")
	if err != nil {
		t.Fatal(err)
	}
	output := func(id string, args ...string) string {
		t.Helper()
		b, e := exec.CommandContext(ctx, "docker", append([]string{"exec", id}, args...)...).CombinedOutput()
		if e != nil {
			t.Fatal(e, string(b))
		}
		return string(b)
	}
	var qdiscs []struct {
		Kind    string
		Root    bool
		Options struct{ Rate int64 }
	}
	raw := output(guard.ID, "tc", "-j", "qdisc", "show", "dev", "eth0")
	if err = json.Unmarshal([]byte(raw), &qdiscs); err != nil {
		t.Fatal(err, raw)
	}
	found := false
	for _, q := range qdiscs {
		if q.Root && q.Kind == "tbf" && q.Options.Rate == profile.MaxEgressBps/8 {
			found = true
		}
	}
	if !found {
		t.Fatalf("kernel rate receipt %s", raw)
	}
	status := output(guard.ID, "cat", "/proc/1/status")
	for _, line := range []string{"CapEff:\t0000000000000000", "CapBnd:\t0000000000000000", "NoNewPrivs:\t1"} {
		if !strings.Contains(status, line) {
			t.Fatalf("missing relay restriction %s", line)
		}
	}
	token, err := drivers.GuestToken(config.GuestKey, s)
	if err != nil {
		t.Fatal(err)
	}
	guest, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
	if err != nil {
		t.Fatal(err)
	}
	defer guest.Close()
	const probe = `import os, pathlib, urllib.request, urllib.error
c = pathlib.Path('/sys/fs/cgroup')
assert (c/'cpu.max').read_text().strip() == '50000 100000'
assert (c/'memory.max').read_text().strip() == '402653184'
assert (c/'memory.swap.max').read_text().strip() == '0'
assert (c/'pids.max').read_text().strip() == '256'
size = os.statvfs('/home/lamp/workspace')
assert 0 < size.f_blocks * size.f_frsize <= 8388608
assert sorted(os.listdir('/sys/class/net')) == ['lo']
try:
 urllib.request.urlopen('http://example.com/', timeout=3)
except urllib.error.HTTPError as err:
 assert err.code == 403
else:
 raise AssertionError('blocked port accepted')`
	var logs bytes.Buffer
	done, err := guest.ExecCommand(ctx, guestd.ExecRequest{SessionID: "envelope", AgentID: "dot-default", AgentVersion: 1, Key: "read-limits", Argv: []string{"python3", "-I", "-c", probe}}, func(e guestd.Event) error { logs.Write(e.Data); return nil })
	if err != nil || done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("guest limits: %v, %v, %s", done.ExitCode, err, logs.String())
	}
	const audit = `import json, os, pathlib, stat
root=pathlib.Path("/var/log/lamp-egress")
st=root.stat()
size=os.statvfs(root)
assert st.st_uid == 0 and stat.S_IMODE(st.st_mode) == 0o700
assert size.f_blocks * size.f_frsize == 16 << 20
lines=[json.loads(line) for segment in root.glob("*.jsonl") for line in segment.read_text().splitlines()]
assert any(line["event"] == "ssrf_block" and line["reason"] == "egress" for line in lines)`
	output(guard.ID, "python3", "-I", "-c", audit)
}
