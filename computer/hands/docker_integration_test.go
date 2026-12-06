package hands

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

// Uses only the two locally built images and this test's fresh host label.
func TestDockerWorkerResetAndPersistentVolume(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local Docker and the built Hands images")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	workerImage := os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE")
	if workerImage == "" {
		workerImage = "lamp-worker:dev"
	}
	desktopImage := os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")
	if desktopImage == "" {
		desktopImage = "lamp-desktop:dev"
	}
	d, err := NewDocker(DockerConfig{DevPersonalVolume: true, WorkerImage: workerImage, DesktopImage: desktopImage})
	if err != nil {
		t.Fatal(err)
	}
	host := "test-" + freshID()
	bundles := skillbundle.NewMemory()
	cfg := Config{HostID: host, Workers: 1, JobDir: t.TempDir(), BundleSource: bundles}
	s, err := New(ctx, cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	owner := api.Scope{TenantID: "test", UserID: freshID()}
	ref, err := s.ref(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		clean, end := context.WithTimeout(context.Background(), 15*time.Second)
		defer end()
		i, ok, err := d.inspect(clean, ref)
		if err != nil {
			t.Error(err)
			return
		}
		if ok {
			if _, err = d.ctl(clean, "rm", "-f", i.ID); err != nil {
				t.Error(err)
				return
			}
			if _, err = d.ctl(clean, "volume", "rm", ref.ID+"-workspace"); err != nil {
				t.Error(err)
			}
		}
	}()
	run := func(lane, code string) string {
		t.Helper()
		q := bundleRequest(t, bundles, "operation", "scripts/operation.py", code)
		q.SessionID, q.Lane = "browser", lane
		r, err := s.Run(ctx, owner, q)
		if err != nil || r.ExitCode != 0 {
			t.Fatalf("script result: %+v %v", r, err)
		}
		return strings.TrimSpace(r.Stdout)
	}
	run(wire.WorkerLane, `from pathlib import Path; Path("marker").write_text("old")`)
	if got := run(wire.WorkerLane, `from pathlib import Path; print(Path("marker").exists())`); got != "False" {
		t.Fatalf("worker retained marker: %s", got)
	}
	run(wire.PersonalLane, `from pathlib import Path; Path("marker").write_text("saved")`)
	h, err := s.Handler("snapshot-fixture")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client, err := wire.NewClient(server.URL, "snapshot-fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := func(q wire.SnapshotRequest) string {
		t.Helper()
		q.AgentID, q.AgentVersion = api.DefaultAgentID, 1
		res, err := client.WorkspaceSnapshot(ctx, owner, q)
		if err != nil || len(res.Digest) != 64 {
			t.Fatalf("docker snapshot %s: %v", q.Action, err)
		}
		return res.Digest
	}
	first := snapshot(wire.SnapshotRequest{Action: "capture", OperationID: "base", SessionID: "browser"})
	run(wire.PersonalLane, `from pathlib import Path; Path("marker").write_text("changed"); Path("new.txt").write_text("new")`)
	second := snapshot(wire.SnapshotRequest{Action: "capture", OperationID: "safety", SessionID: "browser", PreviousDigest: first})
	_, err = client.WorkspaceSnapshot(ctx, owner, wire.SnapshotRequest{Action: "capture", OperationID: "base", SessionID: "browser", PreviousDigest: second, AgentID: api.DefaultAgentID, AgentVersion: 1})
	if !errors.Is(err, api.ErrConflict) {
		t.Fatalf("ambiguous Docker operation ID returned %v", err)
	}
	snapshot(wire.SnapshotRequest{Action: "restore", OperationID: "rewind", SessionID: "browser", TargetDigest: first, SafetyDigest: second})
	if got := run(wire.PersonalLane, `from pathlib import Path; assert not Path("new.txt").exists(); print(Path("marker").read_text())`); got != "saved" {
		t.Fatalf("restored Docker workspace: %q", got)
	}
	snapshot(wire.SnapshotRequest{Action: "clone", OperationID: "fork", SessionID: "branch", SourceSessionID: "browser", TargetDigest: first})
	fence := wire.SnapshotRequest{Action: "abandon", AbandonAction: "clone", OperationID: "late-fork", SessionID: "late-branch", SourceSessionID: "browser", TargetDigest: first, AgentID: api.DefaultAgentID, AgentVersion: 1}
	got, err := client.WorkspaceSnapshot(ctx, owner, fence)
	if err != nil || got.FenceOutcome != wire.SnapshotAbandoned {
		t.Fatalf("Docker fence before clone: %+v %v", got, err)
	}
	fence.Action, fence.AbandonAction = "clone", ""
	if _, err = client.WorkspaceSnapshot(ctx, owner, fence); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("Docker replay passed fence: %v", err)
	}
	branch := bundleRequest(t, bundles, "branch", "scripts/branch.py", `from pathlib import Path; assert Path("marker").read_text() == "saved"; Path("marker").write_text("independent")`)
	branch.SessionID, branch.Lane = "branch", wire.PersonalLane
	if res, err := s.Run(ctx, owner, branch); err != nil || res.ExitCode != 0 {
		t.Fatalf("Docker branch: %+v %v", res, err)
	}
	failure, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "browser", Action: "exec", Command: "sh", Args: []string{"-c", `printf 'diagnostic' >&2; exit 1`}})
	if err != nil || failure.Result == nil || failure.Result.ExitCode != 1 || failure.Result.Stderr != "diagnostic" {
		t.Fatalf("lost the in-container command's failure receipt: %+v, %v", failure.Result, err)
	}
	out, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "stop"})
	if err != nil || out.State != Stopped {
		t.Fatal(out, err)
	}
	if got := run(wire.PersonalLane, `from pathlib import Path; print(Path("marker").read_text())`); got != "saved" {
		t.Fatalf("lost persistent marker: %s", got)
	}
	screen, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "browser", Action: "screenshot"})
	if err != nil || !strings.Contains(string(screen.Data), `"image/png"`) {
		t.Fatal("screenshot unavailable", err)
	}
	run(wire.PersonalLane, `import time, urllib.request
from pathlib import Path
from subprocess import Popen, DEVNULL
Path("index.html").write_text("""<button id="press" onclick="this.textContent='clicks-'+(++window.count)">clicks-0</button>
<input id="entry" aria-label="entry"><script>window.count=0</script>""")
Path("other.html").write_text("<h1>other-tab</h1>")
Popen(["python3","-m","http.server","19123","--bind","127.0.0.1"], stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL, start_new_session=True)
for attempt in range(100):
    try:
        urllib.request.urlopen("http://127.0.0.1:19123/", timeout=1).close()
        break
    except OSError:
        if attempt == 99: raise
        time.sleep(0.05)`)
	scripted := []wire.DesktopRequest{
		{Action: "navigate", URL: "http://127.0.0.1:19123/"},
		{Action: "click", Selector: "#press"},
		{Action: "type", Selector: "#entry", Text: "entered-once"},
	}
	attach := func(q wire.DesktopRequest) {
		t.Helper()
		q.AgentID, q.AgentVersion = api.DefaultAgentID, 1
		req := wire.StartJobRequest{SessionID: "browser", OperationID: q.Action, Desktop: &q}
		job, err := s.AttachOrStartJob(ctx, owner, req)
		for err == nil && job.Status == wire.JobRunning {
			time.Sleep(10 * time.Millisecond)
			job, err = s.GetJob(ctx, owner, wire.GetJobRequest{SessionID: req.SessionID, JobID: job.ID})
		}
		if err != nil || job.Status != wire.JobSucceeded {
			t.Fatalf("%s: %s, %v", q.Action, job.Status, err)
		}
		if _, err := wire.DesktopJobOutput(job); err != nil {
			t.Fatal(err)
		}
	}
	// A read-only snapshot gives the first navigation time to finish loading.
	attach(scripted[0])
	waitForText := func(session, value string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			view, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, Action: "snapshot"})
			if err == nil && strings.Contains(string(view.Data), `"`+value+`"`) {
				return
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("browser snapshot missing %q", value)
	}
	waitForText("browser", "clicks-0")
	if _, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "other", Action: "navigate", URL: "http://127.0.0.1:19123/other.html"}); err != nil {
		t.Fatal(err)
	}
	waitForText("other", "other-tab")
	for _, q := range scripted[1:] {
		attach(q)
	}
	for _, q := range scripted {
		attach(q)
	}
	waitForText("browser", "clicks-1")
	waitForText("browser", "entered-once")
	waitForText("other", "other-tab")
	for _, want := range []string{Stopped, Paused} {
		if want == Paused {
			if _, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "pause"}); err != nil {
				t.Fatal(err)
			}
		}
		s.Close()
		s, err = New(ctx, cfg, d)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, q := range scripted {
			attach(q)
		}
		status, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
		if err != nil || status.State != want {
			t.Fatalf("after controller restart: %q, want %q: %v", status.State, want, err)
		}
		if got := run(wire.PersonalLane, `from pathlib import Path; print(Path("marker").read_text())`); got != "saved" {
			t.Fatalf("controller restart lost workspace marker: %s", got)
		}
	}
}

func TestDockerAgentNamespaces(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local Docker and the built Hands images")
	}
	d, err := NewDocker(DockerConfig{DevPersonalVolume: true,
		WorkerImage:  os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"),
		DesktopImage: os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE"),
	})
	if err != nil {
		t.Fatal(err)
	}
	s := fixture(t, d, Config{HostID: "agents-" + freshID()})
	owner := api.Scope{TenantID: "docker-test", UserID: freshID()}
	ref, err := s.ref(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := d.ResetDesktop(ctx, ref); err != nil {
			t.Error(err)
		}
	})
	const audit = `import os, sys
from pathlib import Path
base=Path(os.environ["LAMP_WORKSPACE_ROOT"])
agent, version, session, action=sys.argv[1:]
assert os.geteuid() == 1000 and os.environ["LAMP_AGENT_VERSION"] == version
assert os.environ["LAMP_AGENT_ID"] == agent
folder=Path(os.environ["LAMP_AGENT_DIR"])
assert folder == base/"agents"/agent and not folder.is_symlink() and folder.stat().st_uid == 1000
assert Path.cwd() == base/"sessions"/session
marker=folder/"scratch"
if action == "write":
    assert not marker.exists()
    marker.write_text(agent)
elif action == "read":
    assert marker.read_text() == agent
`
	auditRequest := bundleRequest(t, s.cfg.BundleSource.(*skillbundle.Memory), "namespace-audit", "scripts/audit.py", audit)
	run := func(lane, session, agent string, version int, action string) {
		t.Helper()
		id, v, err := api.NormalizeAgentRef(agent, version)
		if err != nil {
			t.Fatal(err)
		}
		q := auditRequest
		q.Lane, q.SessionID, q.AgentID, q.AgentVersion = lane, session, agent, version
		q.Args = []string{id, strconv.Itoa(v), session, action}
		res, err := s.Run(t.Context(), owner, q)
		if err != nil || res.ExitCode != 0 {
			t.Fatalf("lane %s session %q agent %s: %+v %v", lane, session, id, res, err)
		}
	}
	run(wire.PersonalLane, "dot-session", api.DefaultAgentID, 1, "write")
	run(wire.PersonalLane, "research-one", "researcher", 2, "write")
	run(wire.PersonalLane, "operate", "operator", 1, "write")
	run(wire.PersonalLane, "research-two", "researcher", 3, "read")
	run(wire.PersonalLane, "research-one", "researcher", 3, "read")
	refused := auditRequest
	refused.Lane, refused.SessionID = wire.PersonalLane, "research-one"
	for _, agent := range []struct {
		id      string
		version int
	}{{"", 0}, {"operator", 1}, {"researcher", 2}} {
		refused.AgentID, refused.AgentVersion = agent.id, agent.version
		if _, err := s.Run(t.Context(), owner, refused); err == nil {
			t.Fatalf("personal session accepted invalid agent %q version %d", agent.id, agent.version)
		}
	}
	run(wire.WorkerLane, "short-task", "researcher", 3, "write")
	run(wire.WorkerLane, "dot-task", api.DefaultAgentID, 1, "write")
}
