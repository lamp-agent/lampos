package dockerdev

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

func TestWorkspaceArchiveOwnershipAndIsolation(t *testing.T) {
	var raw bytes.Buffer
	w := tar.NewWriter(&raw)
	for _, p := range []string{"workspace/state", "workspace/.lamp/traces/log", "workspace/sessions/a/.lamp/drift/image", ".lamp-state/instance", ".lamp-state/jobs/receipt", ".lamp-state/shadow-cas/manifests/digest", ".lamp-state/snapshot-receipts/member"} {
		if err := w.WriteHeader(&tar.Header{Name: p, Typeflag: tar.TypeReg, Size: 1, Mode: 0777, Uid: 19, Gid: 21}); err != nil {
			t.Fatal(err)
		}
		w.Write([]byte("x"))
	}
	w.Close()
	var out bytes.Buffer
	if err := workspaceTar(context.Background(), &out, &raw, 7, false, "x", "none"); err != nil {
		t.Fatal(err)
	}
	r := tar.NewReader(&out)
	got := map[string]int{}
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if (strings.HasPrefix(h.Name, ".lamp-state") || strings.HasPrefix(h.Name, "workspace/.lamp/")) && (h.Mode&0077 != 0 || h.Gid != 0 || h.Uid != 0) {
			t.Fatalf("invalid private path %q", h.Name)
		}
		got[h.Name] = h.Uid
	}
	if len(got) != 9 || got["workspace/sessions/a/.lamp/drift/image"] != 1000 || got["workspace/state"] != 1000 || got[".lamp-state/jobs/receipt"] != 0 || got[".lamp-state/snapshot-receipts/member"] != 0 || got[".lamp-state/shadow-cas/manifests/digest"] != 0 {
		t.Fatalf("ownership: %v", got)
	}
	for _, h := range []*tar.Header{{Name: "workspace/../.lamp-state/jobs", Typeflag: tar.TypeReg}, {Name: "workspace/link", Typeflag: tar.TypeSymlink, Linkname: "outside"}, {Name: "workspace/bin", Typeflag: tar.TypeReg, Mode: 04755}, {Name: "foreign", Typeflag: tar.TypeDir}} {
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		w.Close()
		if err := workspaceTar(context.Background(), io.Discard, &b, 100, false, "x", "none"); err == nil {
			t.Fatalf("accepted unsafe archive name %q", h.Name)
		}
	}
}

func TestDockerRejectsUnsecuredRemoteEndpoint(t *testing.T) {
	for _, endpoint := range []string{"tcp://192.0.2.1:2375", "npipe:////server/pipe/docker", "unix://remote/path", "https://example.org", "npipe:////./pipe/../other"} {
		if _, err := engineDialer(endpoint); err == nil {
			t.Fatalf("accepted endpoint %s", endpoint)
		}
	}
}

func TestGuestBundleMountConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, role string
		mounts     map[string]string
		env        []string
		accept     bool
	}{
		{"guest", "guest", map[string]string{skillRoot: skillTmpfs}, []string{skillRootEnv}, true},
		{"old guest", "guest", map[string]string{"/tmp": "rw,nosuid,nodev,size=32m,mode=1777"}, nil, true},
		{"unmounted", "guest", nil, []string{skillRootEnv}, false},
		{"unadvertised", "guest", map[string]string{skillRoot: skillTmpfs}, nil, false},
		{"wrong destination", "guest", map[string]string{"/home/lamp/skills": skillTmpfs}, nil, false},
		{"unbounded", "guest", map[string]string{skillRoot: "rw,mode=0755"}, []string{skillRootEnv}, false},
		{"world writable", "guest", map[string]string{skillRoot: strings.Replace(skillTmpfs, "0755", "0777", 1)}, []string{skillRootEnv}, false},
		{"redirected", "guest", nil, []string{"LAMP_GUEST_SKILL_DIR=/tmp"}, false},
		{"conflicting settings", "guest", map[string]string{skillRoot: skillTmpfs}, []string{skillRootEnv, "LAMP_GUEST_SKILL_DIR=/tmp"}, false},
		{"sidecar", "relay", map[string]string{skillRoot: skillTmpfs}, []string{skillRootEnv}, false},
		{"isolated egress audit", "egress", map[string]string{egressAuditRoot: egressAuditTmpfs}, nil, true},
		{"missing egress audit", "egress", nil, nil, false},
		{"unbounded egress audit", "egress", map[string]string{egressAuditRoot: "rw,mode=0700"}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTmpfs(tc.role, tc.mounts, tc.env)
			if (err == nil) != tc.accept {
				t.Fatalf("bundle mount admission = %v, accepted = %v", err, tc.accept)
			}
		})
	}
}

func TestColdEgressPolicyBinding(t *testing.T) {
	makeArchive := func(policy string) *bytes.Buffer {
		t.Helper()
		var b bytes.Buffer
		w := tar.NewWriter(&b)
		bindings := map[string]string{".lamp-state/instance": "owner"}
		if policy != "" {
			bindings[".lamp-state/egress-policy"] = policy
		}
		for path, data := range bindings {
			if err := w.WriteHeader(&tar.Header{Name: path, Mode: 0600, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(w, data); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return &b
	}
	for _, tc := range []struct {
		archived, current string
		accepted          bool
	}{
		{"", "none", true}, {"", "filtered-policy", false}, {"filtered-policy", "filtered-policy", true},
		{"filtered-policy", "other-policy", false}, {"none", "filtered-policy", false}, {"filtered-policy", "none", false},
	} {
		err := workspaceTar(context.Background(), io.Discard, makeArchive(tc.archived), 200, false, "owner", tc.current)
		if (tc.accepted && err != nil) || (!tc.accepted && !errors.Is(err, api.ErrForbidden)) {
			t.Fatalf("policy %q -> %q: %v", tc.archived, tc.current, err)
		}
	}
}

func TestDockerRequiresEnforcedLimitsAndRuntime(t *testing.T) {
	t.Setenv("DOCKER_TLS_VERIFY", "")
	var queryCount atomic.Int64
	var response atomic.Value
	report := `{"OSType":"linux","NCPU":3,"MemTotal":4294967296,"MemoryLimit":true,"SwapLimit":true,"PidsLimit":true,"CpuCfsQuota":true,"Runtimes":{"runc":{},"runsc":{}}}`
	response.Store(report)
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1.44/info" {
			t.Error("unexpected Docker request", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		queryCount.Add(1)
		io.WriteString(w, response.Load().(string))
	}))
	defer daemon.Close()
	d, err := New(Config{Host: strings.Replace(daemon.URL, "http:", "tcp:", 1), Image: "guest", Runtime: "runsc", GuestKey: bytes.Repeat([]byte{9}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s := drivers.Spec{Security: security.Default()}
	if err = d.capability(ctx, s); err != nil {
		t.Fatal(err)
	}
	cpu, ram, err := d.HostLimits(ctx)
	if err != nil || cpu != 3000 || ram != 4294967296 {
		t.Fatalf("limits %d,%d,%v", cpu, ram, err)
	}
	s.Security.EgressMode = security.EgressFiltered
	if err = d.capability(ctx, s); !errors.Is(err, api.ErrForbidden) || queryCount.Load() != 2 {
		t.Fatalf("filtered egress admitted: %v", err)
	}
	s.Security = security.Default()
	report = strings.Replace(report, `,"runsc":{}`, "", 1)
	response.Store(report)
	if err = d.capability(ctx, s); err == nil {
		t.Fatal("unavailable runtime accepted")
	}
	d.cfg.Runtime = ""
	report = strings.Replace(report, `"PidsLimit":true`, `"PidsLimit":false`, 1)
	response.Store(report)
	if err = d.capability(ctx, s); err == nil {
		t.Fatal("unenforced PID ceiling accepted")
	}
}

func TestGVisorProvisionedGuestAndGuardTransport(t *testing.T) {
	t.Setenv("DOCKER_TLS_VERIFY", "")
	s := drivers.Spec{NodeID: "node", SandboxID: "test", Generation: 1, Fence: 1, Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, Security: security.Default()}
	s.Security.EgressMode = security.EgressFiltered
	for _, role := range []string{"guest", "egress", "relay"} {
		t.Run(role, func(t *testing.T) {
			var posted atomic.Bool
			daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					http.NotFound(w, r)
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != "/v1.44/containers/create" || r.URL.Query().Get("name") != name(s, role) {
					t.Error("unexpected Engine request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var c struct {
					Env        []string
					HostConfig struct {
						Runtime, NetworkMode string
						CapAdd               []string
						Mounts               []struct{ Type, Source, Target string }
					}
				}
				if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
					t.Error(err)
				}
				h := c.HostConfig
				switch role {
				case "guest":
					if h.Runtime != "runsc" || h.NetworkMode != "none" || !slices.Contains(c.Env, "LAMP_GUEST_EGRESS_TRANSPORT=tls-unix") || slices.Contains(h.CapAdd, "NET_ADMIN") {
						t.Error("guest requires runsc, loopback-only networking and a pinned UDS guard")
					}
				case "egress":
					if h.Runtime != "runc" || h.NetworkMode != "bridge" || !slices.Contains(c.Env, "LAMP_EGRESS_TRANSPORT=tls-unix") || !capsEqual(h.CapAdd, egressInitCaps) || len(h.Mounts) != 1 {
						t.Error("guard must shape its dedicated kernel bridge and authenticate the UDS")
					}
				case "relay":
					if h.Runtime != "runc" || len(h.CapAdd) != 0 {
						t.Error("control relay must use the kernel UDS and zero capabilities")
					}
				}
				for _, m := range h.Mounts {
					if m.Type != "volume" || !(m.Target == ctlRoot && m.Source == name(s, "ctl") || m.Target == stateRoot && m.Source == name(s, "data")) {
						t.Error("unexpected mount in gVisor container")
					}
				}
				posted.Store(true)
				w.WriteHeader(http.StatusCreated)
			}))
			defer daemon.Close()
			d, err := New(Config{Image: "guest", Runtime: "runsc", GuestKey: bytes.Repeat([]byte("g"), 32), Host: strings.Replace(daemon.URL, "http:", "tcp:", 1), AllowedOrigins: []string{"https://example.org"}})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			_, err = d.createContainer(t.Context(), s, role)
			if !errors.Is(err, errMissing) || !posted.Load() {
				t.Fatal("create was not posted and reinspected", err)
			}
		})
	}
}

// LAMP_DOCKERDEV_TEST_IMAGE names a trusted local Linux image containing
// lamp-guestd as its entry point, the fixed relay binary, and a POSIX shell.
func TestDockerGuestColdMigration(t *testing.T) {
	image := os.Getenv("LAMP_DOCKERDEV_TEST_IMAGE")
	if image == "" {
		t.Skip("set LAMP_DOCKERDEV_TEST_IMAGE to an installed Phase 7 guest image")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	key := bytes.Repeat([]byte{'a'}, 32)
	d, err := New(Config{Image: image, GuestKey: key, Runtime: os.Getenv("LAMP_DOCKERDEV_TEST_RUNTIME")})
	if err != nil {
		t.Fatal(err)
	}
	unique := fmt.Sprintf("regression-%d", time.Now().UnixNano())
	s := drivers.Spec{NodeID: "docker-a", SandboxID: unique, Generation: 1, Fence: 1, Owner: api.Scope{TenantID: "lamp-regression", UserID: unique}, Security: security.Default()}
	s.Security.MemoryMB = 128
	s.Security.DiskQuotaMB = 8
	cleanup := func(s drivers.Spec) {
		t.Cleanup(func() {
			clean, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			if err := d.Destroy(clean, s); err != nil {
				t.Error(err)
			}
		})
	}
	client := func(s drivers.Spec) *guestd.Client {
		t.Helper()
		token, err := drivers.GuestToken(key, s)
		if err != nil {
			t.Fatal(err)
		}
		c, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		deadline := time.Now().Add(12 * time.Second)
		for {
			if err = c.Health(ctx); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("guest health: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		return c
	}
	cleanup(s)
	if err := d.Boot(ctx, s, nil); err != nil {
		t.Fatal(err)
	}
	c := client(s)
	agentCommand := guestd.ExecRequest{AgentID: "research", AgentVersion: 2, SessionID: "task-a", Key: "agent-file", Argv: []string{"sh", "-ec", `test "$PWD" = "$LAMP_SESSION_DIR"; test "$LAMP_AGENT_ID" = research; printf persistent > "$LAMP_AGENT_DIR/note"`}}
	if result, err := c.ExecCommand(ctx, agentCommand, nil); err != nil || result.Status != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	mount, err := c.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "skill-mount", Argv: []string{
		"/bin/sh", "-ec", `test "$(stat -c '%u:%g:%a' /opt/lamp/skills)" = "0:0:755" && test ! -w /opt/lamp/skills`,
	}}, nil)
	if err != nil || mount.ExitCode == nil || *mount.ExitCode != 0 {
		t.Fatalf("guest bundle mount ownership: %+v, %v", mount, err)
	}
	if err := c.WriteFile(ctx, "identity.txt", strings.NewReader("restored")); err != nil {
		t.Fatal(err)
	}
	if err := d.Boot(ctx, s, strings.NewReader("an already booted instance must retain its workspace")); err != nil {
		t.Fatal(err)
	}
	probe := guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "state-probe", Argv: []string{"/bin/sh", "-c", "id -u; cat /sys/fs/cgroup/pids.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/cpu.max; ls /sys/class/net; echo once >> run-count"}}
	wantProbe := []string{"1000", fmt.Sprint(s.Security.PIDsMax), fmt.Sprint(int64(s.Security.MemoryMB) << 20), "100000", "100000", "lo"}
	if d.cfg.Runtime == "runsc" {
		// runsc's synthetic procfs/sysfs does not expose the host's cgroup.
		// Verify the resource contract through Docker's runtime inspection.
		if _, err := d.checked(ctx, s, "guest"); err != nil {
			t.Fatal(err)
		}
		probe.Argv[2] = "id -u; echo once >> run-count"
		wantProbe = []string{"1000"}
	}
	var output []byte
	job, err := c.ExecCommand(ctx, probe, func(e guestd.Event) error {
		if e.Stream == "stdout" {
			output = append(output, e.Data...)
		}
		return nil
	})
	if err != nil || job.ExitCode == nil || *job.ExitCode != 0 || !slices.Equal(strings.Fields(string(output)), wantProbe) {
		t.Fatalf("guest security probe: %+v output=%q err=%v", job, output, err)
	}
	capture := wire.SnapshotRequest{Action: "capture", OperationID: "portable-checkpoint", SessionID: probe.SessionID, AgentID: probe.AgentID, AgentVersion: probe.AgentVersion}
	checkpoint, err := c.WorkspaceSnapshot(ctx, capture)
	if err != nil || len(checkpoint.Digest) != 64 {
		t.Fatal("portable checkpoint", checkpoint, err)
	}
	// Fill only /dev/null-backed zeroes, without creating an unbounded file.
	full, err := c.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "quota-check", Argv: []string{"/bin/sh", "-c", "dd if=/dev/zero of=quota-test bs=1M count=10 2>/dev/null; rc=$?; rm -f quota-test; exit $rc"}}, nil)
	if err != nil || full.ExitCode == nil || *full.ExitCode == 0 {
		t.Fatalf("8 MiB workspace accepted 10 MiB: %+v, %v", full, err)
	}
	if err := d.Pause(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := d.Resume(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := c.Quiesce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Pause(ctx, s); err != nil {
		t.Fatal(err)
	}
	var snapshot bytes.Buffer
	if err := d.ExportWorkspace(ctx, s, &snapshot); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := d.Destroy(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := d.volumes(ctx, s, "data", false); !errors.Is(err, errMissing) {
		t.Fatalf("old node retained workspace volume: %v", err)
	}
	foreign := s
	foreign.Owner.UserID += "other"
	foreign.Generation++
	cleanup(foreign)
	if err := d.Boot(ctx, foreign, bytes.NewReader(snapshot.Bytes())); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("wrong workspace owner was admitted: %v", err)
	}
	if _, err := d.inspect(ctx, foreign, "guest"); !errors.Is(err, errMissing) {
		t.Fatalf("published mismatched guest: %v", err)
	}
	next := s
	next.NodeID = "docker-b"
	next.Generation++
	next.Fence++
	cleanup(next)
	if err := d.Boot(ctx, next, &snapshot); err != nil {
		t.Fatal(err)
	}
	restored := client(next)
	clone := wire.SnapshotRequest{Action: "clone", OperationID: "portable-fork", SessionID: "forked-session", SourceSessionID: capture.SessionID, TargetDigest: checkpoint.Digest, AgentID: capture.AgentID, AgentVersion: capture.AgentVersion}
	if _, err := restored.WorkspaceSnapshot(ctx, clone); err != nil {
		t.Fatalf("materialize checkpoint on replacement node: %v", err)
	}
	agentCommand.Key, agentCommand.AgentVersion = "upgraded-agent", 3
	agentCommand.Argv = []string{"sh", "-ec", `test "$LAMP_AGENT_VERSION" = 3 && test "$(cat "$LAMP_AGENT_DIR/note")" = persistent`}
	if result, err := restored.ExecCommand(ctx, agentCommand, nil); err != nil || result.Status != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	for path, want := range map[string]string{"identity.txt": "restored", "sessions/desktop-test/run-count": "once\n", "sessions/forked-session/run-count": "once\n", "agents/research/note": "persistent"} {
		r, err := restored.ReadFile(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil || string(b) != want {
			t.Fatalf("%s contents %q err=%v", path, b, err)
		}
	}
	again, err := restored.AttachOrStartJob(ctx, probe)
	if err != nil || again.ID != job.ID || again.ExitCode == nil {
		t.Fatalf("lost job receipt: %+v, %v", again, err)
	}
}

// This opt-in acceptance case also needs upstream HTTPS connectivity from
// the Docker daemon. Only the fixed IANA example origin is contacted.
func TestDockerGuestFilteredEgress(t *testing.T) {
	image := os.Getenv("LAMP_DOCKERDEV_FILTERED_TEST_IMAGE")
	if image == "" {
		t.Skip("set LAMP_DOCKERDEV_FILTERED_TEST_IMAGE to the installed Phase 7 guest image")
	}
	testGuestFilteredEgress(t, image, os.Getenv("LAMP_DOCKERDEV_TEST_RUNTIME"))
}

func TestGVisorGuestFilteredEgress(t *testing.T) {
	image := os.Getenv("LAMP_GVISOR_FILTERED_TEST_IMAGE")
	if image == "" {
		t.Skip("set LAMP_GVISOR_FILTERED_TEST_IMAGE on a Docker node with runsc --host-uds=all")
	}
	testGuestFilteredEgress(t, image, "runsc")
}

func testGuestFilteredEgress(t *testing.T, image, runtime string) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg := Config{Image: image, Runtime: runtime, GuestKey: bytes.Repeat([]byte("f"), 32), AllowedOrigins: []string{"https://example.com"}}
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	unique := fmt.Sprintf("egress-%d", time.Now().UnixNano())
	s := drivers.Spec{NodeID: "docker-egress-a", SandboxID: unique, Generation: 1, Fence: 1, Owner: api.Scope{TenantID: "lamp-regression", UserID: unique}, Security: security.Default()}
	s.Security.EgressMode = security.EgressFiltered
	s.Security.MemoryMB, s.Security.DiskQuotaMB = 128, 8
	cleanup := func(d *Driver, s drivers.Spec) {
		t.Cleanup(func() {
			clean, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			if err := d.Destroy(clean, s); err != nil {
				t.Error(err)
			}
		})
	}
	cleanup(d, s)
	if err = d.Boot(ctx, s, nil); err != nil {
		t.Fatal(err)
	}
	token, err := drivers.GuestToken(cfg.GuestKey, s)
	if err != nil {
		t.Fatal(err)
	}
	client, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	const check = `import os,socket,urllib.request,urllib.error
assert os.getuid() == 1000
assert os.environ["HTTPS_PROXY"] == "http://127.0.0.1:17382"
assert not os.access("/run/lamp/egress.sock", os.R_OK)
for url in ("http://not-approved.invalid/", "http://169.254.169.254/", "http://10.0.0.1/"):
    try:
        urllib.request.urlopen(url,timeout=3)
    except urllib.error.HTTPError as e:
        assert e.code == 403, e.code
    else:
        raise RuntimeError("accepted disallowed destination")
try:
    socket.create_connection(("192.0.2.1",443),.5)
except OSError:
    pass
else:
    raise RuntimeError("guest had a direct route")
with urllib.request.urlopen("https://example.com/",timeout=20) as response:
    assert response.status == 200 and b"Example Domain" in response.read(8192)
`
	var log bytes.Buffer
	job, err := client.ExecCommand(ctx, guestd.ExecRequest{SessionID: "desktop-test", AgentID: "dot-default", AgentVersion: 1, Key: "egress-allowlist", Argv: []string{"python3", "-I", "-c", check}}, func(e guestd.Event) error {
		if log.Len() < 8192 {
			log.Write(e.Data)
		}
		return nil
	})
	if err != nil || job.ExitCode == nil || *job.ExitCode != 0 {
		t.Fatalf("filtered HTTPS check: %+v %v %s", job, err, log.String())
	}
	cfg.AllowedOrigins = []string{"https://example.org"}
	other, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Boot(ctx, s, nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("reattached with changed egress policy: %v", err)
	}
	if err := client.Quiesce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Pause(ctx, s); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := d.ExportWorkspace(ctx, s, &archive); err != nil {
		t.Fatal(err)
	}
	if err := d.Destroy(ctx, s); err != nil {
		t.Fatal(err)
	}
	next := s
	next.NodeID = "docker-egress-b"
	next.Generation++
	next.Fence++
	cleanup(d, next)
	if err := other.Boot(ctx, next, bytes.NewReader(archive.Bytes())); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("migrated under a different egress policy: %v", err)
	}
	if _, err := other.inspect(ctx, next, "guest"); !errors.Is(err, errMissing) {
		t.Fatalf("wrong policy published a guest: %v", err)
	}
	for _, role := range []string{"relay", "egress"} {
		if _, err := other.inspect(ctx, next, role); !errors.Is(err, errMissing) {
			t.Fatalf("failed boot retained %s: %v", role, err)
		}
	}
	for _, role := range []string{"ctl", "data"} {
		if _, err := other.volumes(ctx, next, role, false); !errors.Is(err, errMissing) {
			t.Fatalf("failed boot retained %s volume: %v", role, err)
		}
	}
	if err := d.Boot(ctx, next, &archive); err != nil {
		t.Fatal(err)
	}
	guard, err := d.checked(ctx, next, "egress")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.action(ctx, guard.ID, "stop?t=0"); err != nil {
		t.Fatal(err)
	}
	if err := d.Boot(ctx, next, nil); err == nil {
		t.Fatal("resumed a filtered guest whose guard had stopped")
	}
}
