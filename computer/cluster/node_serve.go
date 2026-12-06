package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/drivers/dockerdev"
	"github.com/lamp-agent/lampos/computer/drivers/firecracker"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	hostpressure "github.com/lamp-agent/lampos/computer/internal/pressure"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
	"github.com/lamp-agent/lampos/computer/skillcache"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type NodeCapacity struct {
	CPUMillis   int64 `json:"cpu_millis"`
	MemoryBytes int64 `json:"memory_bytes"`
	DiskBytes   int64 `json:"disk_bytes"`
}

type NodeConfig struct {
	DataRegion        string                       `json:"data_region"`
	ID                string                       `json:"id"`
	StateDir          string                       `json:"state_dir"`
	SkillCacheBytes   int64                        `json:"skill_cache_bytes,omitempty"`
	Driver            string                       `json:"driver"`
	WorkerDriver      string                       `json:"worker_driver"`
	DesktopImage      string                       `json:"desktop_image"`
	WorkerImage       string                       `json:"worker_image"`
	DockerHost        string                       `json:"docker_host"`
	EgressOrigins     []string                     `json:"egress_origins"`
	ControlURL        string                       `json:"control_url"`
	HeartbeatInterval Duration                     `json:"heartbeat_interval"`
	Capacity          NodeCapacity                 `json:"capacity"`
	CapacityPath      string                       `json:"capacity_path"`
	DiskHighWatermark float64                      `json:"disk_high_watermark"`
	DiskLowWatermark  float64                      `json:"disk_low_watermark"`
	WorkerSecurity    security.SandboxSecuritySpec `json:"worker_security"`
	S3                struct {
		Endpoint string `json:"endpoint"`
		Bucket   string `json:"bucket"`
		Region   string `json:"region"`
	} `json:"s3"`
	Firecracker struct {
		Binary       string `json:"binary"`
		Jailer       string `json:"jailer"`
		Kernel       string `json:"kernel"`
		RootFS       string `json:"rootfs"`
		WorkerRootFS string `json:"worker_rootfs"`
		JailDir      string `json:"jail_dir"`
		UIDBase      int    `json:"uid_base"`
		UIDCount     int    `json:"uid_count"`
	} `json:"firecracker"`
}

var nodeIDPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

func nodeEndpoint(raw string, dev bool, originOnly bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || originOnly && u.Path != "" && u.Path != "/" {
		return false
	}
	if u.Scheme == "https" {
		return !dev || !originOnly
	}
	// An object-store sidecar can use numeric loopback independently of the
	// node-to-controller mTLS policy.
	return (dev || !originOnly) && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()
}

func (n *NodeConfig) normalize(dev bool) error {
	if !nodeIDPattern.MatchString(n.ID) || n.ID == "." || n.ID == ".." || !filepath.IsAbs(n.StateDir) || !nodeEndpoint(n.ControlURL, dev, true) || !nodeEndpoint(n.S3.Endpoint, dev, false) {
		return fmt.Errorf("%w: invalid node id, state directory, controller or object endpoint", api.ErrInvalid)
	}
	if n.Capacity.CPUMillis <= 0 || n.Capacity.MemoryBytes <= 0 || n.Capacity.DiskBytes <= 0 {
		return fmt.Errorf("%w: positive node capacity required", api.ErrInvalid)
	}
	if n.HeartbeatInterval == 0 {
		n.HeartbeatInterval = Duration(5 * time.Second)
	}
	if n.HeartbeatInterval <= 0 {
		return fmt.Errorf("%w: heartbeat interval", api.ErrInvalid)
	}
	if n.CapacityPath == "" {
		n.CapacityPath = n.StateDir
		if n.Driver == "firecracker" || n.WorkerDriver == "firecracker" {
			n.CapacityPath = n.Firecracker.JailDir
		}
	}
	if n.DiskHighWatermark == 0 {
		n.DiskHighWatermark = .9
	}
	if n.DiskLowWatermark == 0 {
		n.DiskLowWatermark = min(.8, n.DiskHighWatermark*.9)
	}
	if !(n.DiskLowWatermark > 0 && n.DiskLowWatermark < n.DiskHighWatermark && n.DiskHighWatermark <= 1) {
		return fmt.Errorf("%w: node disk watermarks", api.ErrInvalid)
	}
	if n.WorkerDriver == "" {
		n.WorkerDriver = n.Driver
	}
	if path := n.Firecracker.WorkerRootFS; path != "" && (n.WorkerDriver != "firecracker" || !filepath.IsAbs(path) || filepath.Clean(path) != path) {
		return fmt.Errorf("%w: worker_rootfs requires a Firecracker worker and an absolute canonical image path", api.ErrInvalid)
	}
	if n.WorkerImage == "" {
		n.WorkerImage = n.DesktopImage
	}
	if !filepath.IsAbs(n.CapacityPath) {
		return fmt.Errorf("%w: absolute capacity_path required", api.ErrInvalid)
	}
	var err error
	n.WorkerSecurity, err = n.WorkerSecurity.Normalize()
	if err != nil {
		return err
	}
	filteredDriver := func(driver string) bool {
		return driver == "docker_dev" || driver == "gvisor" || driver == "firecracker"
	}
	if len(n.EgressOrigins) > 0 {
		if !filteredDriver(n.Driver) && !filteredDriver(n.WorkerDriver) {
			return fmt.Errorf("%w: egress_origins requires a filtered-egress driver", api.ErrInvalid)
		}
		if err := egress.ValidateOrigins(n.EgressOrigins); err != nil {
			return fmt.Errorf("%w: egress_origins: %w", api.ErrInvalid, err)
		}
	}
	if n.WorkerSecurity.EgressMode == security.EgressFiltered && (!filteredDriver(n.WorkerDriver) || len(n.EgressOrigins) == 0) {
		return fmt.Errorf("%w: filtered workers require a compatible driver and configured egress_origins", api.ErrInvalid)
	}
	return nil
}

func nodeGuestKey() ([]byte, error) {
	value := os.Getenv("LAMP_CLUSTER_GUEST_KEY")
	for _, encoding := range []*base64.Encoding{base64.StdEncoding.Strict(), base64.RawStdEncoding.Strict()} {
		key, err := encoding.DecodeString(value)
		if err == nil && len(key) >= 32 && !strings.ContainsAny(value, "\r\n") {
			return key, nil
		}
	}
	return nil, errors.New("LAMP_CLUSTER_GUEST_KEY must contain at least 32 base64-encoded key bytes")
}

type laneBackend struct{ kind, image string }

func (n *NodeConfig) lanes() (laneBackend, laneBackend) {
	personal := laneBackend{n.Driver, n.DesktopImage}
	worker := laneBackend{n.WorkerDriver, n.WorkerImage}
	if personal.kind == "mock" {
		personal.image = ""
	}
	if worker.kind == "mock" {
		worker.image = ""
	}
	if personal.kind == "firecracker" {
		personal.image = n.Firecracker.RootFS
	}
	if worker.kind == "firecracker" {
		worker.image = n.Firecracker.WorkerRootFS
		if worker.image == "" {
			worker.image = n.Firecracker.RootFS
		}
	}
	return personal, worker
}

func (n *NodeConfig) registry(ctx context.Context, key []byte, register func(*plugin.Registry) error) (*plugin.Registry, error) {
	docker := func(runtime string) func(context.Context, drivers.Lane) (drivers.HypervisorDriver, error) {
		return func(_ context.Context, lane drivers.Lane) (drivers.HypervisorDriver, error) {
			return dockerdev.New(dockerdev.Config{Host: n.DockerHost, Image: lane.Image, Runtime: runtime, GuestKey: key, AllowedOrigins: n.EgressOrigins})
		}
	}
	factories := map[string]func(context.Context, drivers.Lane) (drivers.HypervisorDriver, error){
		"docker_dev": docker(""),
		"gvisor":     docker("runsc"),
		"firecracker": func(_ context.Context, lane drivers.Lane) (drivers.HypervisorDriver, error) {
			f := n.Firecracker
			return firecracker.New(firecracker.Config{Binary: f.Binary, Jailer: f.Jailer, Kernel: f.Kernel, RootFS: lane.Image, JailDir: f.JailDir, UIDBase: f.UIDBase, UIDCount: f.UIDCount, GuestKey: key, AllowedOrigins: n.EgressOrigins})
		},
		"mock": func(context.Context, drivers.Lane) (drivers.HypervisorDriver, error) {
			return mock.New(filepath.Join(n.StateDir, "mock-volumes"), key)
		},
	}
	r := plugin.NewRegistry()
	for _, name := range []string{n.Driver, n.WorkerDriver} {
		if open, ok := factories[name]; ok {
			delete(factories, name)
			p := drivers.Factory{Base: plugin.Base{Name: "sandbox." + name, Slot: plugin.SlotSandboxDriver}, Open: open}
			if err := r.Register(p, nil, plugin.WithTimeout(30*time.Minute)); err != nil {
				return nil, err
			}
		}
	}
	if register != nil {
		if err := register(r); err != nil {
			return nil, err
		}
	}
	if err := r.Start(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (n *NodeConfig) backend(ctx context.Context, r *plugin.Registry, lane laneBackend, key []byte) (drivers.HypervisorDriver, error) {
	guestToken := func(s drivers.Spec) (string, error) {
		if s.NodeID != n.ID {
			return "", api.ErrForbidden
		}
		return drivers.GuestToken(key, s)
	}
	return drivers.Open(ctx, r, lane.kind, drivers.NodeLane(lane.image, guestToken))
}

func closeBackend(d drivers.HypervisorDriver) {
	if c, ok := d.(io.Closer); ok {
		_ = c.Close()
	}
}

type hostCapacity struct {
	cpu, memory, disk, freeDisk int64
}

type daemonCapacity interface {
	HostLimits(context.Context) (cpuMillis, memoryBytes int64, err error)
}

type nodeInventory interface {
	ActiveSandboxes(context.Context) (int, error)
}

func nodeTelemetry(ctx context.Context, n *NodeConfig, agent nodeInventory, daemon daemonCapacity, pressure bool) (scheduler.Node, bool, error) {
	h, err := measureHost(n.CapacityPath)
	if err != nil {
		return scheduler.Node{}, pressure, err
	}
	if daemon != nil {
		cpu, mem, err := daemon.HostLimits(ctx)
		if err != nil {
			return scheduler.Node{}, pressure, err
		}
		h.cpu, h.memory = min(h.cpu, cpu), min(h.memory, mem)
	}
	active, err := agent.ActiveSandboxes(ctx)
	if err != nil {
		return scheduler.Node{}, pressure, err
	}
	report, next, err := n.report(h, active, pressure)
	report.MemoryPressure = hostpressure.High()
	return report, next, err
}

func scaledBytes(blocks uint64, unit uint64) int64 {
	if unit == 0 {
		return 0
	}
	if blocks > math.MaxInt64/unit {
		return math.MaxInt64
	}
	return int64(blocks * unit)
}

func (n *NodeConfig) report(physical hostCapacity, active int, pressure bool) (scheduler.Node, bool, error) {
	if physical.cpu <= 0 || physical.memory <= 0 || physical.disk <= 0 || physical.freeDisk < 0 || physical.freeDisk > physical.disk || active < 0 {
		return scheduler.Node{}, false, api.ErrInvalid
	}
	used := 1 - float64(physical.freeDisk)/float64(physical.disk)
	pressure = used >= n.DiskHighWatermark || pressure && used > n.DiskLowWatermark
	capacity := scheduler.Resources{CPUMillis: min(n.Capacity.CPUMillis, physical.cpu), MemoryBytes: min(n.Capacity.MemoryBytes, physical.memory), DiskBytes: min(n.Capacity.DiskBytes, physical.disk)}
	if pressure {
		// Keep existing reservations and reduce the advertised disk budget to
		// zero. Each managed workspace needs positive disk, so the allocator
		// can place it elsewhere while cold eviction frees this volume.
		capacity.DiskBytes = 0
	}
	return scheduler.Node{ID: n.ID, DataRegion: n.DataRegion, Capacity: capacity, ActiveSandboxes: active}, pressure, nil
}

func serveNode(ctx context.Context, c ServeConfig) error {
	return serveNodeWithPlugins(ctx, c, nil)
}

func serveNodeWithPlugins(ctx context.Context, c ServeConfig, register func(*plugin.Registry) error) error {
	if c.Node == nil {
		return api.ErrInvalid
	}
	n := *c.Node
	if err := n.normalize(c.DevBearer); err != nil {
		return err
	}
	key, err := nodeGuestKey()
	if err != nil {
		return err
	}
	bearer := ""
	if c.DevBearer {
		bearer = os.Getenv("LAMP_CLUSTER_NODE_TOKEN")
		if strings.TrimSpace(bearer) == "" || strings.ContainsAny(bearer, "\r\n") {
			return errors.New("LAMP_CLUSTER_NODE_TOKEN required for development")
		}
	}
	client, err := clusterHTTPClient(c)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	objects, err := s3.New(s3.Config{Endpoint: n.S3.Endpoint, Bucket: n.S3.Bucket, Region: n.S3.Region, AccessKey: os.Getenv("LAMP_S3_ACCESS_KEY"), SecretKey: os.Getenv("LAMP_S3_SECRET_KEY"), SessionToken: os.Getenv("LAMP_S3_SESSION_TOKEN")})
	if err != nil {
		return err
	}
	archive, err := snapshot.New(objects, n.S3.Bucket, snapshot.Limits{MaxBytes: 5 << 30, MaxCompressedBytes: 5 << 30})
	if err != nil {
		return err
	}
	personalLane, workerLane := n.lanes()
	registry, err := n.registry(ctx, key, register)
	if err != nil {
		return err
	}
	defer func() {
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := registry.Close(shutdown); err != nil {
			slog.Warn("sandbox driver registry shutdown incomplete")
		}
	}()
	personal, err := n.backend(ctx, registry, personalLane, key)
	if err != nil {
		return err
	}
	defer closeBackend(personal)
	workers := personal
	if workerLane != personalLane {
		workers, err = n.backend(ctx, registry, workerLane, key)
		if err != nil {
			return err
		}
		defer closeBackend(workers)
	}
	a, err := node.New(node.Config{ID: n.ID, StateDir: n.StateDir, GuestKey: key, Personal: personal, Workers: workers, Archive: archive, WorkerSecurity: n.WorkerSecurity, BundleSource: skillcache.S3Source{Client: objects}, SkillCacheBytes: n.SkillCacheBytes})
	if err != nil {
		return err
	}
	defer a.Close()
	if _, err := measureHost(n.CapacityPath); err != nil {
		return fmt.Errorf("measure node capacity: %w", err)
	}
	daemon, _ := personal.(daemonCapacity)
	if daemon == nil {
		daemon, _ = workers.(daemonCapacity)
	}
	live, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	ready := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ready:
		case <-live.Done():
			return
		}
		interval := time.Duration(n.HeartbeatInterval)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		pressure := false
		for {
			probe, stop := context.WithTimeout(live, min(interval, 10*time.Second))
			report, next, err := nodeTelemetry(probe, &n, a, daemon, pressure)
			if err == nil {
				pressure = next
				health, finish := context.WithTimeout(probe, min(interval/4, 250*time.Millisecond))
				plugins := activeDrivers(health, registry, &n)
				finish()
				err = sendHeartbeat(probe, client, n.ControlURL, bearer, report, pressure, n.WorkerSecurity, n.Driver, plugins...)
			}
			stop()
			if err != nil && live.Err() == nil {
				slog.Warn("computer node heartbeat failed", "node_id", n.ID)
			}
			select {
			case <-live.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() { cancel(); <-done }()
	return serveHTTP(live, c, node.Handler(a, bearer), func() { close(ready) })
}
