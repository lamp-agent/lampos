package hands

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type countedBundle struct {
	data  []byte
	reads int
}

func (s *countedBundle) OpenBundle(context.Context, string) (io.ReadCloser, error) {
	s.reads++
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

type bundleFile struct{ path, data string }

func archiveFixture(t *testing.T, name string, entries ...bundleFile) []byte {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	z.Name = name
	w := tar.NewWriter(z)
	for _, entry := range entries {
		h := tar.Header{Name: entry.path, Size: int64(len(entry.data)), Mode: skillbundle.Mode(entry.path), Format: tar.FormatUSTAR}
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(w, entry.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func bundleRequest(t *testing.T, store *skillbundle.Memory, name, path, source string) wire.RunRequest {
	t.Helper()
	data := archiveFixture(t, name, bundleFile{"SKILL.md", "# " + name + "\n"}, bundleFile{path, source})
	digest := skillbundle.Digest(data)
	key, err := skillbundle.ObjectKey(digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key, skillbundle.MediaType, data); err != nil {
		t.Fatal(err)
	}
	return wire.RunRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Skill: name, BundleDigest: digest, Path: path, Lane: wire.WorkerLane, SessionID: "primary-alice"}
}

func bundleFixture(t *testing.T) (*countedBundle, wire.RunRequest) {
	t.Helper()
	data := archiveFixture(t, "clock",
		bundleFile{"SKILL.md", "# Clock\n"},
		bundleFile{"references/line.txt", "immutable asset"},
		bundleFile{"scripts/run.py", `import os, pathlib, sys, json
p = pathlib.Path(__file__)
assert p.stat().st_uid == 0 and p.stat().st_mode & 0o222 == 0
assert not os.access(p, os.W_OK)
assert json.load(sys.stdin) == {"x": 12} and sys.argv[1:] == ["quoted arg"]
assert os.environ["LAMP_SKILL_VALUE"] == "with spaces"
assert os.environ["LAMP_AGENT_ID"] == "deep-researcher" and os.environ["LAMP_AGENT_VERSION"] == "2"
assert pathlib.Path(os.environ["LAMP_AGENT_DIR"]) == pathlib.Path(os.environ["LAMP_WORKSPACE_ROOT"])/"agents/deep-researcher"
print(p.parent.parent.joinpath("references/line.txt").read_text(), os.getcwd())
`},
	)
	return &countedBundle{data: data}, wire.RunRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Lane: wire.WorkerLane, Skill: "clock", Path: "scripts/run.py", BundleDigest: skillbundle.Digest(data), Args: []string{"quoted arg"}, Stdin: []byte(`{"x":12}`), Env: map[string]string{"LAMP_SKILL_VALUE": "with spaces"}, SessionID: "task-one", SessionKind: "TASK_SUBSESSION", SessionTitle: "Local test"}
}

func TestBundleReceiptsBindDigestAndScopeAcrossRetries(t *testing.T) {
	src, q := bundleFixture(t)
	s := fixture(t, NewMock(), Config{BundleSource: src})
	ctx := t.Context()
	if _, err := s.Run(ctx, alice, q); err != nil {
		t.Fatal(err)
	}
	bad := q
	bad.Skill = "other"
	if _, err := s.Run(ctx, alice, bad); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("skill name was not bound to verified contents: %v", err)
	}
	bad = q
	bad.BundleDigest = ""
	if _, err := s.Run(ctx, alice, bad); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("missing digest: %v", err)
	}
	bad = q
	bad.Env = map[string]string{"PATH": "/tmp"}
	if _, err := s.Run(ctx, alice, bad); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("interpreter environment accepted: %v", err)
	}
	job := wire.StartJobRequest{SessionID: q.SessionID, OperationID: "once", Run: q}
	receipt, err := s.AttachOrStartJob(ctx, alice, job)
	if err != nil || receipt.BundleDigest != q.BundleDigest || receipt.SourceHash != wire.BundleScriptFingerprint(q.BundleDigest, q.Path) {
		t.Fatal(receipt, err)
	}
	job.Run.SessionTitle = "renamed"
	if repeat, err := s.AttachOrStartJob(ctx, alice, job); err != nil || repeat.ID != receipt.ID {
		t.Fatal(repeat, err)
	}
	job.Run.SessionID = "different"
	if _, err := s.AttachOrStartJob(ctx, alice, job); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("nested session bypass", err)
	}
	job.Run.SessionID = job.SessionID
	job.Run.BundleDigest = "sha256:" + strings.Repeat("0", 64)
	if _, err := s.AttachOrStartJob(ctx, alice, job); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mutable job bundle", err)
	}
}

func TestDockerExecutesPinnedSkillBundle(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires the standalone Docker images")
	}
	worker, desktop := os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")
	if worker == "" {
		worker = "lamp-worker:dev"
	}
	if desktop == "" {
		desktop = "lamp-desktop:dev"
	}
	d, err := NewDocker(DockerConfig{DevPersonalVolume: true, WorkerImage: worker, DesktopImage: desktop})
	if err != nil {
		t.Fatal(err)
	}
	src, q := bundleFixture(t)
	s := fixture(t, d, Config{HostID: "bundle-test-" + freshID(), BundleSource: src})
	q.Lane, q.AgentID, q.AgentVersion = wire.PersonalLane, "deep-researcher", 2
	owner := api.Scope{TenantID: "bundle-fixture", UserID: freshID()}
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
	for _, session := range []string{"task-one", "task-two"} {
		q.SessionID = session
		result, err := s.Run(t.Context(), owner, q)
		if err != nil || result.ExitCode != 0 || strings.TrimSpace(result.Stdout) != "immutable asset "+Workspace+"/sessions/"+session {
			t.Fatalf("%+v: %v", result, err)
		}
	}
	missing := q
	missing.Path = "scripts/missing.py"
	if _, err := s.Run(t.Context(), owner, missing); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing cached script", err)
	}
	if src.reads != 1 {
		t.Fatalf("verified bundle fetched %d times for one sandbox", src.reads)
	}
	check := func(session, code string) {
		t.Helper()
		out, err := s.Desktop(t.Context(), owner, wire.DesktopRequest{SessionID: session, SessionKind: "TASK_SUBSESSION", AgentID: q.AgentID, AgentVersion: q.AgentVersion, Action: "exec", Command: "python3", Args: []string{"-I", "-c", code}})
		if err != nil || out.Result == nil || out.Result.ExitCode != 0 {
			t.Fatalf("workspace assertions: %+v %v", out.Result, err)
		}
	}
	check("task-one", `import os, pathlib, json
base = pathlib.Path(os.environ["LAMP_WORKSPACE_ROOT"])
idx = base/"sessions/index.json"
assert os.geteuid() == 1000 and pathlib.Path.cwd().stat().st_uid == 1000
assert idx.stat().st_uid == 0 and not os.access(idx, os.W_OK)
assert not os.access(base/"sessions", os.W_OK)
assert {r["session_id"] for r in json.loads(idx.read_text())} == {"task-one","task-two"}
assert all((r["agent_id"], r["agent_version"]) == ("deep-researcher",2) for r in json.loads(idx.read_text()))
(base/"shared/retain").write_text("retained")
pathlib.Path("file").write_text("first")`)
	check("task-two", `from pathlib import Path
assert Path("../task-one/file").read_text()=="first"
Path("file").write_text("second")`)
	if err := s.PurgeWorkspace(t.Context(), owner, "task-one"); err != nil {
		t.Fatal(err)
	}
	if err := s.PurgeWorkspace(t.Context(), owner, "task-one"); err != nil {
		t.Fatal("purge retry", err)
	}
	check("task-two", `import json, os
from pathlib import Path
base=Path(os.environ["LAMP_WORKSPACE_ROOT"])
assert Path("file").read_text()=="second" and (base/"shared/retain").read_text()=="retained"
assert not Path("../task-one").exists() and not os.access("../.purged-task-one", os.W_OK)
assert [row["session_id"] for row in json.loads(Path("../index.json").read_text())] == ["task-two"]`)
	q.SessionID = "task-one"
	if _, err := s.Run(t.Context(), owner, q); err == nil {
		t.Fatal("purged session re-admitted")
	}
}

func TestSkillJobRequiresBundleDigestBeforeRecording(t *testing.T) {
	s := fixture(t, NewMock(), Config{})
	_, run := bundleFixture(t)
	run.BundleDigest = ""
	q := wire.StartJobRequest{SessionID: run.SessionID, OperationID: "one", Run: run}
	if _, err := s.AttachOrStartJob(t.Context(), alice, q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted asynchronous job without digest", err)
	}
	if len(s.jobs.active) != 0 {
		t.Fatal("rejected request created a job")
	}
}
