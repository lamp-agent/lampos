package hands

import (
	"context"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestDockerCancelIsolatedProcessGroupAndReceipt(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local Docker and the built Hands images")
	}
	d, err := NewDocker(DockerConfig{DevPersonalVolume: true, WorkerImage: os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), DesktopImage: os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")})
	if err != nil {
		t.Fatal(err)
	}
	s := fixture(t, d, Config{HostID: "cancel-" + freshID(), MaxRuntime: time.Minute})
	owner := api.Scope{TenantID: "cancel-test", UserID: freshID()}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	ref, err := s.ref(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := d.ResetDesktop(ctx, ref); err != nil {
			t.Error(err)
		}
	})
	if _, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}); err != nil {
		t.Fatal(err)
	}
	bundles := s.cfg.BundleSource.(*skillbundle.Memory)
	victim := bundleRequest(t, bundles, "cancel-script", "scripts/cancel.py", `import subprocess, sys
subprocess.run([sys.executable, "-c", """
import os, signal, time
from pathlib import Path
signal.signal(signal.SIGTERM, signal.SIG_IGN)
os.mkfifo('/tmp/cancel-gate')
fd = os.open('/tmp/cancel-gate', os.O_RDONLY | os.O_NONBLOCK)
Path('/tmp/cancel-ready').touch()
while not os.read(fd, 1): time.sleep(0.01)
Path('/tmp/cancel-late-write').touch()
"""], check=True)
`)
	victim.Lane, victim.SessionID = wire.PersonalLane, "to-cancel"
	var revoked atomic.Bool
	jobContext := context.WithValue(withJobRun(ctx, "run-under-test"), jobWatchKey{}, jobWatch{
		check: func(context.Context, api.Scope, identity.Actor) error {
			if revoked.Load() {
				return api.ErrRunCanceled
			}
			return nil
		},
	})
	request := wire.StartJobRequest{SessionID: victim.SessionID, OperationID: "one", Run: victim}
	receipt, err := s.AttachOrStartJob(jobContext, owner, request)
	if err != nil {
		t.Fatal(err)
	}

	// Run a second legitimate scoped exec concurrently on the very same
	// container. It must retain its stdin, remain alive, and complete normally.
	other := bundleRequest(t, bundles, "sibling-script", "scripts/stay.py", `import json, sys, time
from pathlib import Path
assert json.load(sys.stdin) == {"received":"unchanged"}
Path('/tmp/sibling-ready').touch()
while not Path('/tmp/sibling-release').exists(): time.sleep(0.02)
print('sibling finished')
`)
	other.Lane, other.SessionID = wire.PersonalLane, "sibling"
	other.Stdin = []byte(`{"received":"unchanged"}`)
	type completion struct {
		result wire.Result
		err    error
	}
	sibling := make(chan completion, 1)
	go func() {
		r, err := d.RunBundle(ctx, ref, other, bundles)
		sibling <- completion{r, err}
	}()
	check := func(code string) (wire.Result, error) {
		return d.command(ctx, nil, 1024, "exec", ref.ID, "python3", "-I", "-c", code)
	}
	for {
		probe, e := check("from pathlib import Path; raise SystemExit(not all(Path('/tmp/'+f+'-ready').exists() for f in ['cancel','sibling']))")
		if e != nil {
			t.Fatal(e)
		}
		if probe.ExitCode == 0 {
			break
		}
		select {
		case early := <-sibling:
			t.Fatalf("sibling exited before cancellation: %+v", early)
		case <-time.After(25 * time.Millisecond):
		}
	}
	revoked.Store(true)
	deadline := time.Now().Add(8 * time.Second)
	for receipt.Status == wire.JobRunning && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		receipt, err = s.GetJob(jobContext, owner, wire.GetJobRequest{SessionID: victim.SessionID, JobID: receipt.ID})
		if err != nil {
			t.Fatal(err)
		}
	}
	if receipt.Status != wire.JobCanceled {
		t.Fatalf("owner cancellation: %+v", receipt)
	}
	again, err := s.AttachOrStartJob(jobContext, owner, request)
	if err != nil || again.ID != receipt.ID || again.Status != wire.JobCanceled {
		t.Fatalf("job retry: %+v, %v", again, err)
	}
	probe, err := check(`import os, errno
from pathlib import Path
try:
    writer = os.open('/tmp/cancel-gate', os.O_WRONLY | os.O_NONBLOCK)
except OSError as e:
    assert e.errno == errno.ENXIO
else:
    os.write(writer, b'x')
    raise RuntimeError('canceled child still running')
assert not Path('/tmp/cancel-late-write').exists()
Path('/tmp/sibling-release').touch()
`)
	if err != nil || probe.ExitCode != 0 {
		t.Fatalf("post-cancel probe: %+v %v", probe, err)
	}
	got := <-sibling
	if got.err != nil || got.result.ExitCode != 0 || strings.TrimSpace(got.result.Stdout) != "sibling finished" {
		t.Fatalf("cancellation interrupted the other session: %+v", got)
	}
}
