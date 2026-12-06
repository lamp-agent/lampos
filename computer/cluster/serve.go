package cluster

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	process "github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/plugin"
	_ "github.com/lib/pq"
)

type Duration time.Duration

func (d *Duration) UnmarshalJSON(raw []byte) error {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return errors.New("duration must be a string")
	}
	v, err := time.ParseDuration(value)
	if err != nil || v <= 0 {
		return errors.New("duration must be positive")
	}
	*d = Duration(v)
	return nil
}
func (d Duration) or(fallback time.Duration) time.Duration {
	if d == 0 {
		return fallback
	}
	return time.Duration(d)
}

type ServeConfig struct {
	Role      string         `json:"role"`
	Listen    string         `json:"listen"`
	DevBearer bool           `json:"dev_bearer"`
	TLS       TLSFiles       `json:"tls"`
	Control   *ControlConfig `json:"control"`
	Node      *NodeConfig    `json:"node"`
}

type PoolSettings struct {
	DataRegion        string   `json:"data_region"`
	Fleet             string   `json:"fleet"`
	TargetReady       int      `json:"target_ready"`
	MaxWorkers        int      `json:"max_workers"`
	LeaseTTL          Duration `json:"lease_ttl"`
	ReconcileInterval Duration `json:"reconcile_interval"`
}

type ControlConfig struct {
	ID               string                       `json:"id"`
	Hosts            []string                     `json:"hosts"`
	Nodes            map[string]string            `json:"nodes"`
	JobDir           string                       `json:"job_dir"`
	RuntimeURL       string                       `json:"runtime_url"`
	Strategy         string                       `json:"strategy"`
	TargetWatermark  float64                      `json:"target_watermark"`
	HeartbeatTTL     Duration                     `json:"heartbeat_ttl"`
	WarmIdleTimeout  Duration                     `json:"warm_idle_timeout"`
	ColdIdleTimeout  Duration                     `json:"cold_idle_timeout"`
	ReapInterval     Duration                     `json:"reap_interval"`
	MaxRuntime       Duration                     `json:"max_runtime"`
	LeaseTTL         Duration                     `json:"lease_ttl"`
	PersonalSecurity security.SandboxSecuritySpec `json:"personal_security"`
	WorkerSecurity   security.SandboxSecuritySpec `json:"worker_security"`
	Pool             PoolSettings                 `json:"pool"`
}

// ServeFile composes exactly one deployment role. Secret values come from the
// process environment and certificate files, never the JSON configuration.
func ServeFile(ctx context.Context, path string) error {
	return ServeFileWithPlugins(ctx, path, nil)
}

// ServeFileWithPlugins lets a compiled node distribution add driver factories
// before startup. Controller processes never load host drivers.
func ServeFileWithPlugins(ctx context.Context, path string, register func(*plugin.Registry) error) error {
	serve, err := PrepareFile(path, register)
	if err != nil {
		return err
	}
	return serve(ctx)
}

// PrepareFile checks the complete typed role document before process exporters
// or listeners start. The returned function owns exactly that validated profile.
func PrepareFile(path string, register func(*plugin.Registry) error) (func(context.Context) error, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var c ServeConfig
	if err = process.DecodeJSON(f, &c, 128<<10); err != nil {
		return nil, err
	}
	if err = validateServeConfig(c); err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		if c.Role == "node" {
			return serveNodeWithPlugins(ctx, c, register)
		}
		return serveControl(ctx, c)
	}, nil
}

func validateServeConfig(c ServeConfig) error {
	switch c.Role {
	case "control":
		if c.Control == nil || c.Node != nil || c.Control.ID == "" || len(c.Control.Nodes) == 0 || !filepath.IsAbs(c.Control.JobDir) {
			return errors.New("control requires id, node origins and an absolute job_dir")
		}
	case "node":
		if c.Node == nil || c.Control != nil || c.Node.DataRegion != "" && !api.ValidDataRegion(c.Node.DataRegion) {
			return errors.New("node requires its own role configuration")
		}
	default:
		return errors.New("unknown cluster role")
	}
	if err := process.TCPListen(c.Listen, true); err != nil {
		return errors.New("invalid cluster listen address")
	}
	host, _, _ := net.SplitHostPort(c.Listen)
	if !c.DevBearer {
		if c.TLS.CertFile == "" || c.TLS.KeyFile == "" || c.TLS.CAFile == "" {
			return errors.New("cluster TLS requires cert_file, key_file and ca_file")
		}
		return nil
	}
	if !net.ParseIP(host).IsLoopback() || c.TLS != (TLSFiles{}) {
		return errors.New("development bearer requires a numeric loopback listener without TLS configuration")
	}
	for _, name := range []string{"LAMP_COMPUTERD_SIGNING_KEY_FILE", "LAMP_COMPUTERD_ED25519_SEED", "LAMP_IDENTITY_JWKS", "LAMP_IDENTITY_JWKS_FILE"} {
		if os.Getenv(name) != "" {
			return errors.New("development bearer conflicts with configured workload identity")
		}
	}
	token := os.Getenv("LAMP_CLUSTER_NODE_TOKEN")
	if !clusterSecret(token) {
		return errors.New("set LAMP_CLUSTER_NODE_TOKEN for loopback node RPC")
	}
	if c.Control != nil {
		handsToken := os.Getenv("LAMP_HANDS_TOKEN")
		if !clusterSecret(handsToken) || handsToken == token {
			return errors.New("set a distinct LAMP_HANDS_TOKEN for the loopback Hands endpoint")
		}
	}
	return nil
}
func clusterSecret(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.ContainsAny(s, "\r\n")
}

func controlPG(ctx context.Context, dsn string, limit int, sessionLocks bool) (*sql.DB, error) {
	var db *sql.DB
	var err error
	if sessionLocks {
		// The lifecycle repository pins a connection for session advisory locks.
		if direct := os.Getenv("LAMP_CLUSTER_PG_DIRECT_DSN"); strings.TrimSpace(direct) != "" {
			dsn = direct
		}
		db, err = sql.Open("postgres", dsn)
		if err != nil {
			return nil, errors.New("open cluster PostgreSQL lock pool")
		}
		db.SetMaxOpenConns(limit)
		db.SetMaxIdleConns(limit / 4)
		db.SetConnMaxIdleTime(5 * time.Minute)
	} else {
		db, err = pgpool.Open(ctx, dsn, limit, os.Getenv)
		if err != nil {
			return nil, err
		}
	}
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := process.CheckSchema(check, db, "postgres"); err != nil {
		db.Close()
		return nil, err
	}
	// Resolve the migrated tables on the selected primary before serving or
	// reserving any worker capacity.
	_, err = db.ExecContext(check, `SELECT n.node_id, n.data_region, p.fleet, v.visit_id, s.sandbox_id, w.id, r.node_id, x.operation_hash FROM computer_nodes n, computer_pool_policies p, computer_sandbox_visits v, computer_cluster_sandboxes s, computer_pool_slots w, computer_reservations r, computer_reset_receipts x LIMIT 0`)
	if err != nil {
		db.Close()
		return nil, errors.New("cluster PostgreSQL unavailable or migrations missing")
	}
	var phasesReady bool
	if err = db.QueryRowContext(check, `SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='computer_cluster_sandboxes'::regclass AND conname='computer_cluster_sandboxes_phase_v2' AND convalidated)`).Scan(&phasesReady); err != nil || !phasesReady {
		db.Close()
		return nil, errors.New("cluster requires the PostgreSQL computer cluster migration")
	}
	var readOnly bool
	if err = db.QueryRowContext(check, "SELECT current_setting('transaction_read_only')::boolean").Scan(&readOnly); err != nil || readOnly {
		db.Close()
		return nil, errors.New("cluster control requires a writable PostgreSQL primary")
	}
	return db, nil
}

func serveControl(ctx context.Context, c ServeConfig) error {
	control := c.Control
	makeHandler, err := controlAuth(c)
	if err != nil {
		return err
	}
	client, err := clusterHTTPClient(c)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	var bearer string
	if c.DevBearer {
		bearer = os.Getenv("LAMP_CLUSTER_NODE_TOKEN")
	}
	nodes, err := node.NewRemote(control.Nodes, client, bearer, control.WorkerSecurity)
	if err != nil {
		return err
	}
	defer nodes.Close()
	dsn := os.Getenv("LAMP_CLUSTER_PG_DSN")
	if strings.TrimSpace(dsn) == "" {
		return errors.New("set LAMP_CLUSTER_PG_DSN for the writable control database")
	}
	allocatorDB, err := controlPG(ctx, dsn, 32, false)
	if err != nil {
		return err
	}
	defer allocatorDB.Close()
	lifecycleDB, err := controlPG(ctx, dsn, 32, true)
	if err != nil {
		return err
	}
	defer lifecycleDB.Close()
	fleet, err := scheduler.NewPostgres(allocatorDB, scheduler.Config{Strategy: control.Strategy, TargetWatermark: control.TargetWatermark, HeartbeatTTL: time.Duration(control.HeartbeatTTL)})
	if err != nil {
		return err
	}
	// A controller may serve several driver types. Attribute a wake to the
	// destination's authenticated heartbeat, including after a relocation.
	var pressureMu sync.Mutex
	nodeDrivers := make(map[string]string)
	driverForNode := func(id string) string {
		pressureMu.Lock()
		defer pressureMu.Unlock()
		if driver := nodeDrivers[id]; driver != "" {
			return driver
		}
		return "unknown"
	}
	manager, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewPostgres(lifecycleDB), Allocator: fleet, Nodes: nodes, DriverForNode: driverForNode,
		Security: control.PersonalSecurity, WarmIdleTimeout: time.Duration(control.WarmIdleTimeout), ColdIdleTimeout: time.Duration(control.ColdIdleTimeout)})
	if err != nil {
		return err
	}
	pool := control.Pool
	if pool.Fleet == "" {
		pool.Fleet = "cluster-workers"
	}
	if pool.TargetReady == 0 {
		pool.TargetReady = 2
	}
	if pool.MaxWorkers == 0 {
		pool.MaxWorkers = max(4, pool.TargetReady)
	}
	workerSecurity, err := control.WorkerSecurity.Normalize()
	if err != nil {
		return err
	}
	workers, err := scheduler.NewFleetPool(scheduler.PoolConfig{DataRegion: pool.DataRegion, Fleet: pool.Fleet, TargetReady: pool.TargetReady, MaxWorkers: pool.MaxWorkers, LeaseTTL: time.Duration(pool.LeaseTTL),
		Resources: scheduler.Resources{CPUMillis: int64(workerSecurity.CPUMilli), MemoryBytes: int64(workerSecurity.MemoryMB) << 20, DiskBytes: int64(workerSecurity.DiskQuotaMB) << 20}}, fleet, nodes)
	if err != nil {
		return err
	}
	live, cancel := context.WithCancel(ctx)
	defer cancel()
	inventory := &driverInventory{ttl: control.HeartbeatTTL.or(30 * time.Second)}
	s, err := hands.New(live, hands.Config{HostID: control.ID, Hosts: control.Hosts, JobDir: control.JobDir, DriverInventory: inventory,
		MaxRuntime: time.Duration(control.MaxRuntime), LeaseTTL: time.Duration(control.LeaseTTL), Cluster: &Hands{Manager: manager, Nodes: nodes, Pool: workers}}, nil)
	if err != nil {
		return err
	}
	defer s.Close()
	public, err := makeHandler(s)
	if err != nil {
		return err
	}
	pressureAt := map[string]time.Time{}
	onHeartbeat := func(report heartbeatPayload) {
		nodeID, high, driver := report.ID, report.DiskPressure, report.Driver
		inventory.observe(nodeID, report.Plugins)
		pressureMu.Lock()
		defer pressureMu.Unlock()
		switch driver {
		case "mock", "docker_dev", "gvisor", "firecracker":
			nodeDrivers[nodeID] = driver
		default:
			delete(nodeDrivers, nodeID)
		}
		if high {
			pressureAt[nodeID] = time.Now()
		} else {
			delete(pressureAt, nodeID)
		}
	}
	var bg sync.WaitGroup
	runPool := func() {
		defer bg.Done()
		_ = workers.Run(live, pool.ReconcileInterval.or(time.Second), func(err error) {
			if !errors.Is(err, scheduler.ErrCapacity) {
				slog.Warn("cluster worker reconciliation will retry", "error", err)
			}
		})
	}
	runReaper := func() {
		defer bg.Done()
		tick := time.NewTicker(control.ReapInterval.or(30 * time.Second))
		defer tick.Stop()
		for {
			select {
			case <-live.Done():
				return
			case <-tick.C:
				if err := manager.Reap(live); err != nil && live.Err() == nil {
					slog.Warn("cluster idle sweep will retry", "error", err)
				}
				pressureMu.Lock()
				var pressured []string
				for id, at := range pressureAt {
					if time.Since(at) < control.HeartbeatTTL.or(30*time.Second) {
						pressured = append(pressured, id)
					} else {
						delete(pressureAt, id)
					}
				}
				pressureMu.Unlock()
				for _, id := range pressured {
					if _, err := manager.EvictNode(live, id, 8); err != nil && live.Err() == nil {
						slog.Warn("cluster disk-pressure eviction will retry", "node_id", id, "error", err)
					}
				}
			}
		}
	}
	defer func() { cancel(); bg.Wait() }()
	return serveHTTP(live, c, withHeartbeat(public, control, bearer, fleet, onHeartbeat), func() {
		bg.Add(2)
		go runPool()
		go runReaper()
	})
}

func controlAuth(c ServeConfig) (func(*hands.Service) (http.Handler, error), error) {
	if c.DevBearer {
		token := os.Getenv("LAMP_HANDS_TOKEN")
		return func(s *hands.Service) (http.Handler, error) { return s.Handler(token) }, nil
	}
	origin := c.Control.RuntimeURL
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return nil, errors.New("runtime_url requires HTTPS or numeric loopback HTTP")
	}
	auth, err := hands.LoadComputerAuthority()
	if err != nil {
		return nil, err
	}
	check, err := hands.NewLeaseChecker(origin, auth)
	if err != nil {
		return nil, fmt.Errorf("runtime lease checker: %w", api.ErrInvalid)
	}
	return func(s *hands.Service) (http.Handler, error) { return s.SignedHandler(auth, check) }, nil
}
