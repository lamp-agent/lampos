package hands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/admission"
)

func TestStandaloneEnvelopeRejectsUnboundedWorkspaces(t *testing.T) {
	var config DockerConfig
	if err := config.SetEnvelope(`{"workspace_quota_mb":8,"cpu_quota_millicores":250,"max_egress_bps":64000}`); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`null`, `{}{}`, `{"unknown":1}`, `{"max_egress_bps":-1}`} {
		var cfg DockerConfig
		if err := cfg.SetEnvelope(bad); err == nil {
			t.Fatal("accepted invalid standalone envelope", bad)
		}
	}
	for _, c := range []DockerConfig{
		{Envelope: config.Envelope, DevPersonalVolume: true},
		{Envelope: &admission.SandboxEnvelope{EgressMode: admission.EgressFiltered}},
	} {
		if err := c.applyEnvelope(); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("unsupported configuration accepted", err)
		}
	}
	if err := config.applyEnvelope(); err != nil {
		t.Fatal(err)
	}
	d := &Docker{cfg: config}
	if err := d.admitEnvelope(Resource{Lane: wire.PersonalLane}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unbounded volume admitted", err)
	}
	worker := Resource{Lane: wire.WorkerLane}
	var info inspect
	h := &info.HostConfig
	h.NetworkMode = "none"
	h.Memory = int64(config.Envelope.MemoryMB) << 20
	h.MemorySwap = h.Memory
	h.PidsLimit = int64(config.Envelope.PIDsMax)
	h.NanoCpus = 250e6
	h.Tmpfs = map[string]string{Workspace: d.workspaceOptions()}
	if err := d.checkEnvelope(info, worker); err != nil {
		t.Fatal(err)
	}
	delete(h.Tmpfs, Workspace)
	if err := d.checkEnvelope(info, worker); err == nil {
		t.Fatal("missing tmpfs accepted")
	}
}

func TestStandaloneWorkerKernelEnvelope(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local worker and desktop images")
	}
	for _, tc := range []struct{ name, profile string }{
		{"default production profile", ""},
		{"explicit profile", `{"workspace_quota_mb":8,"cpu_quota_millicores":250,"memory_limit_mb":96,"max_pids":32}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DockerConfig{WorkerImage: os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), DesktopImage: os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")}
			if tc.profile != "" {
				if err := cfg.SetEnvelope(tc.profile); err != nil {
					t.Fatal(err)
				}
			}
			assertWorkerKernelEnvelope(t, cfg)
		})
	}
}

func assertWorkerKernelEnvelope(t *testing.T, cfg DockerConfig) {
	t.Helper()
	driver, err := NewDocker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	r := Resource{ID: "lamp-worker-" + freshID(), Host: "standalone-envelope-" + freshID(), Lane: wire.WorkerLane}
	if err := driver.Recover(ctx, r.Host); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := driver.Remove(cleanup, r); err != nil {
			t.Error(err)
		}
	})
	if err := driver.Warm(ctx, r); err != nil {
		t.Fatal(err)
	}
	i, ok, err := driver.inspect(ctx, r)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	s := driver.cfg.Envelope
	probe := fmt.Sprintf(`import os,pathlib
c=pathlib.Path('/sys/fs/cgroup')
quota,period=map(int,(c/'cpu.max').read_text().split())
assert quota*1000==period*%d
assert int((c/'pids.max').read_text())==%d
assert int((c/'memory.max').read_text())==%d
assert int((c/'memory.swap.max').read_text())==0
s=os.statvfs(os.getcwd())
assert s.f_frsize*s.f_blocks==%d
assert os.listdir('/sys/class/net')==['lo']`, s.CPUMilli, s.PIDsMax, int64(s.MemoryMB)<<20, int64(s.DiskQuotaMB)<<20)
	result, err := driver.command(ctx, nil, 8192, "exec", i.ID, "python3", "-I", "-c", probe)
	if err != nil || result.ExitCode != 0 {
		t.Fatal(err, result)
	}
}

// Omitting the envelope at the normal constructor must still reach the same
// inspection and personal-workspace admission checks as an explicit profile.
func TestDefaultStandaloneDockerRequiresEnvelope(t *testing.T) {
	bin := t.TempDir()
	name := "docker"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	if err := os.WriteFile(filepath.Join(bin, name), []byte("fixture"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	d, err := NewDocker(DockerConfig{WorkerImage: "worker", DesktopImage: "desktop"})
	if err != nil {
		t.Fatal(err)
	}
	want := admission.DefaultSandboxEnvelope()
	if d.cfg.Envelope == nil || *d.cfg.Envelope != want {
		t.Fatalf("unexpected default envelope %+v", d.cfg.Envelope)
	}
	if err := d.EnsureDesktop(t.Context(), Resource{Lane: wire.PersonalLane}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("personal lane reached Docker without a quota-backed workspace: %v", err)
	}
	if err := d.checkEnvelope(inspect{}, Resource{Lane: wire.WorkerLane}); err == nil {
		t.Fatal("unbounded worker admitted")
	}
	dev, err := NewDocker(DockerConfig{WorkerImage: "worker", DesktopImage: "desktop", DevPersonalVolume: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := dev.checkEnvelope(inspect{}, Resource{Lane: wire.PersonalLane}); err == nil {
		t.Fatal("fixture admitted without CPU/memory/network limits")
	}
}
