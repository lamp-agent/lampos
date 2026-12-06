package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func openTestBackend(t *testing.T, n NodeConfig, name string, key []byte) (drivers.HypervisorDriver, error) {
	t.Helper()
	n.Driver, n.WorkerDriver = name, name
	r, err := n.registry(t.Context(), key, nil)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	return n.backend(t.Context(), r, laneBackend{name, n.DesktopImage}, key)
}

func TestNodeDiskPressureAdmissionAndPhysicalCeiling(t *testing.T) {
	n := NodeConfig{ID: "one", Capacity: NodeCapacity{CPUMillis: 8000, MemoryBytes: 8000, DiskBytes: 1000}, DiskHighWatermark: .9, DiskLowWatermark: .8}
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pressure := false
	for i, probe := range []struct {
		free int64
		high bool
	}{{11, false}, {9, true}, {15, true}, {21, false}} {
		report, next, err := n.report(hostCapacity{cpu: 2000, memory: 3000, disk: 100, freeDisk: probe.free}, 3, pressure)
		if err != nil || next != probe.high || report.Capacity.CPUMillis != 2000 || report.Capacity.MemoryBytes != 3000 || report.ActiveSandboxes != 3 {
			t.Fatal(i, report, next, err)
		}
		pressure = next
		if err := fleet.Heartbeat(t.Context(), report); err != nil {
			t.Fatal(err)
		}
		req := scheduler.Request{Owner: api.Scope{TenantID: "t", UserID: "u"}, OperationID: "op", SandboxID: "disk", Resources: scheduler.Resources{CPUMillis: 1, MemoryBytes: 1, DiskBytes: 1}}
		// Each placement needs a fresh operation and sandbox identity.
		req.OperationID = string(rune('a' + i))
		req.SandboxID = req.OperationID
		_, err = fleet.Reserve(t.Context(), req)
		if probe.high && !errors.Is(err, scheduler.ErrCapacity) || !probe.high && err != nil {
			t.Fatal(i, err)
		}
	}
}

func TestNodeEndpointAndDriverConfig(t *testing.T) {
	n := NodeConfig{ID: "node-1", StateDir: t.TempDir(), Driver: "mock", ControlURL: "http://127.0.0.1:9001", Capacity: NodeCapacity{1, 1, 1}}
	n.S3.Endpoint = "http://127.0.0.1:9000"
	if err := n.normalize(true); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		dev bool
		url string
	}{{true, "http://example.org/"}, {false, "http://127.0.0.1/"}, {false, "https://example.org/other"}, {false, "https://user:password@example.org"}, {true, "https://127.0.0.1"}}
	for _, tc := range cases {
		copy := n
		copy.ControlURL = tc.url
		if err := copy.normalize(tc.dev); err == nil {
			t.Fatal("accepted invalid controller endpoint")
		}
	}
	if _, err := openTestBackend(t, n, "unknown", []byte("k")); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	t.Setenv("LAMP_CLUSTER_GUEST_KEY", base64.StdEncoding.EncodeToString(make([]byte, 11)))
	if _, err := nodeGuestKey(); err == nil {
		t.Fatal("accepted short node key")
	}
}

func TestNodeAdminEgressOriginsReachDocker(t *testing.T) {
	t.Setenv("DOCKER_TLS_VERIFY", "")
	config := NodeConfig{ID: "node-1", StateDir: t.TempDir(), ControlURL: "http://127.0.0.1:9010",
		DockerHost: "tcp://127.0.0.1:9011", DesktopImage: "guest", Capacity: NodeCapacity{1, 1, 1}}
	config.S3.Endpoint = "http://127.0.0.1:9012"
	if err := json.Unmarshal([]byte(`{"driver":"docker_dev","worker_driver":"gvisor","worker_security":{"egress_mode":"filtered"},"egress_origins":["https://example.org"]}`), &config); err != nil {
		t.Fatal(err)
	}
	if err := config.normalize(true); err != nil {
		t.Fatal(err)
	}
	for _, driver := range []string{"docker_dev", "gvisor"} {
		backend, err := openTestBackend(t, config, driver, bytes.Repeat([]byte{5}, 32))
		if err != nil {
			t.Fatal(err)
		}
		closeBackend(backend)
		invalid := config
		invalid.EgressOrigins = []string{"https://example.org/private-path"}
		if _, err := openTestBackend(t, invalid, driver, bytes.Repeat([]byte{5}, 32)); err == nil {
			t.Fatal("node driver ignored invalid origin", driver)
		}
	}
	for _, driver := range []string{"mock", "unknown"} {
		invalid := config
		invalid.WorkerDriver = driver
		if err := invalid.normalize(true); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("unsupported filtered worker", driver, err)
		}
	}
	config.Driver, config.WorkerDriver = "firecracker", "firecracker"
	if err := config.normalize(true); err != nil {
		t.Fatal("Firecracker rejected a filtered profile", err)
	}
	for _, origins := range [][]string{{"https://example.org/private"}, {"https://127.0.0.1"}, make([]string, 65)} {
		invalid := config
		invalid.EgressOrigins = origins
		if err := invalid.normalize(true); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("Firecracker accepted invalid origins", err)
		}
	}
	config.EgressOrigins = nil
	if err := config.normalize(true); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("filtered worker accepted an empty allowlist", err)
	}
}

func TestFirecrackerWorkerImageSelection(t *testing.T) {
	dir := t.TempDir()
	n := NodeConfig{ID: "node", StateDir: dir, Driver: "firecracker", ControlURL: "http://127.0.0.1:9000", Capacity: NodeCapacity{1, 1, 1}}
	n.S3.Endpoint = "http://127.0.0.1:9001"
	n.Firecracker.JailDir = dir
	n.Firecracker.RootFS = filepath.Join(dir, "personal.ext4")
	if err := n.normalize(true); err != nil {
		t.Fatal(err)
	}
	a, b := n.lanes()
	if a != b || a.image != n.Firecracker.RootFS {
		t.Fatal("legacy shared image changed", a, b)
	}
	workerImage := filepath.Join(dir, "headless.ext4")
	patch, err := json.Marshal(map[string]any{"firecracker": map[string]string{"worker_rootfs": workerImage}})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(patch, &n); err != nil {
		t.Fatal(err)
	}
	if err := n.normalize(true); err != nil {
		t.Fatal(err)
	}
	a, b = n.lanes()
	if a == b || a.image != n.Firecracker.RootFS || b.image != workerImage || b.kind != "firecracker" {
		t.Fatal("distinct worker image ignored", a, b)
	}
	n.WorkerDriver = "docker_dev"
	if err := n.normalize(true); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("wrong worker driver accepted FC override", err)
	}
	n.WorkerDriver = "firecracker"
	n.Firecracker.WorkerRootFS = "relative.ext4"
	if err := n.normalize(true); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("relative worker image accepted", err)
	}
}

type reportedHost struct{ err error }

func (d reportedHost) HostLimits(context.Context) (int64, int64, error) { return 1, 1024, d.err }
func (d reportedHost) ActiveSandboxes(context.Context) (int, error)     { return 4, nil }

func TestNodeTelemetryUsesDockerVMResources(t *testing.T) {
	n := NodeConfig{ID: "node", CapacityPath: t.TempDir(), Capacity: NodeCapacity{1000, 64 << 20, 1024}, DiskHighWatermark: 1, DiskLowWatermark: .8}
	host := reportedHost{}
	got, _, err := nodeTelemetry(t.Context(), &n, host, host, false)
	if err != nil || got.Capacity.CPUMillis != 1 || got.Capacity.MemoryBytes != 1024 || got.ActiveSandboxes != 4 {
		t.Fatal(got, err)
	}
	host.err = errors.New("daemon unavailable")
	if _, _, err := nodeTelemetry(t.Context(), &n, host, host, false); !errors.Is(err, host.err) {
		t.Fatal("unavailable daemon reported healthy", err)
	}
}

// Run the real node HTTP service and in-process guest driver. The controller
// receives actual heartbeat JSON; object storage is untouched by fresh boot.
func TestServeNodeHeartbeatsCountLiveGuestsAndStop(t *testing.T) {
	token := "test-private-node"
	t.Setenv("LAMP_CLUSTER_NODE_TOKEN", token)
	t.Setenv("LAMP_CLUSTER_GUEST_KEY", base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	t.Setenv("LAMP_S3_ACCESS_KEY", "testkey")
	t.Setenv("LAMP_S3_SECRET_KEY", "testsecret")
	beats := make(chan heartbeatPayload, 128)
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != heartbeatPath || r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var b heartbeatPayload
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			w.WriteHeader(400)
			return
		}
		select {
		case beats <- b:
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer control.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	n := NodeConfig{ID: "node-heartbeat", ControlURL: control.URL, StateDir: t.TempDir(), Driver: "mock", HeartbeatInterval: Duration(25 * time.Millisecond), Capacity: NodeCapacity{1000, 64 << 20, 128 << 20}}
	n.S3.Endpoint, n.S3.Bucket = control.URL, "test-bucket"
	cfg := ServeConfig{Role: "node", Listen: addr, DevBearer: true, Node: &n}
	// A failed bind must not refresh an old scheduler lease.
	if err := serveNode(t.Context(), cfg); err == nil {
		t.Fatal("listener collision accepted")
	}
	if len(beats) != 0 {
		t.Fatal("registered without a listening socket")
	}
	ln.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serveNode(ctx, cfg); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case e := <-done:
			if e != nil {
				t.Error(e)
			}
		case <-time.After(2 * time.Second):
			t.Error("node shutdown timed out")
		}
	})
	wait := func(want int) {
		t.Helper()
		maxWait := time.NewTimer(3 * time.Second)
		defer maxWait.Stop()
		for {
			select {
			case b := <-beats:
				if b.ID != n.ID || b.CPU <= 0 || b.Memory <= 0 {
					t.Fatal("invalid node report", b)
				}
				if len(b.Plugins) != 1 || b.Plugins[0].ID != "sandbox.mock" || b.Plugins[0].Kind != plugin.SlotSandboxDriver {
					t.Fatal("active driver missing from heartbeat", b.Plugins)
				}
				if b.Active == want {
					return
				}
			case err := <-done:
				t.Fatal("node stopped before requested heartbeat", err)
			case <-maxWait.C:
				t.Fatalf("timed out waiting for active=%d", want)
			}
		}
	}
	wait(0)
	remote, err := node.NewRemote(map[string]string{n.ID: "http://" + addr}, nil, token)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	spec := drivers.Spec{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, SandboxID: "sandbox", NodeID: n.ID, Generation: 1, Fence: 1, Security: security.Default()}
	if err := remote.Boot(t.Context(), spec, nil); err != nil {
		t.Fatal(err)
	}
	wait(1)
	if err := remote.Pause(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	wait(0)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat loop did not stop")
	}
	for len(beats) > 0 {
		<-beats
	}
	select {
	case <-beats:
		t.Fatal("heartbeat after node shutdown")
	case <-time.After(75 * time.Millisecond):
	}
}
