// Package hands owns isolated worker and desktop execution on a computer host.
package hands

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const Workspace = "/home/lamp/workspace"
const (
	Running      = "RUNNING"
	Paused       = "PAUSED"
	Stopped      = "STOPPED"
	Provisioning = "PROVISIONING"
)

var ErrCapacity = fault.Limit(time.Second, errors.New("Hands capacity exhausted"))
var ErrWrongHost = errors.New("desktop assigned to a different host")
var ErrUnavailable = fault.New(fault.TransientUpstream, errors.New("computer backend unavailable"))
var errExecutionUnknown = errors.New("sandbox operation outcome unknown")
var errNotDispatched = errors.New("sandbox operation was not dispatched")

// BeforeDispatch records a proven placement or connection failure before the
// operation could have reached a guest.
func BeforeDispatch(err error) error { return errors.Join(errNotDispatched, err) }

// Once a driver accepts an operation, a transport error is not an exit status.
// Drivers may identify a failure observed before the command reached execution.
func executionError(err error) error {
	if err == nil || errors.Is(err, errNotDispatched) || errors.Is(err, api.ErrInvalid) ||
		errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrConflict) || errors.Is(err, ErrCapacity) {
		return err
	}
	return errors.Join(errExecutionUnknown, err)
}

type Resource struct {
	ID, Host, OwnerKey, Lane string
}

// Driver owns only resources labeled for the configured host. Every operation
// addresses an immutable container instance and validates its ownership first.
type Driver interface {
	Recover(context.Context, string) error
	Warm(context.Context, Resource) error
	Remove(context.Context, Resource) error
	RunBundle(context.Context, Resource, wire.RunRequest, BundleSource) (wire.Result, error)
	EnsureDesktop(context.Context, Resource) error
	State(context.Context, Resource) (string, error)
	Transition(context.Context, Resource, string) error
	Operate(context.Context, Resource, wire.DesktopRequest) (wire.DesktopResult, error)
	Stream(context.Context, Resource, bool) (io.ReadWriteCloser, error)
}

// ClusterBackend operates inside the authenticated owner's scheduled sandbox.
// The service retains the public authorization, job journal and control leases.
type ClusterBackend interface {
	Run(context.Context, api.Scope, string, wire.RunRequest) (wire.Result, error)
	Desktop(context.Context, api.Scope, string, wire.DesktopRequest) (wire.DesktopResult, error)
	Stream(context.Context, api.Scope, bool) (io.ReadWriteCloser, error)
}

type Config struct {
	// MemoryPressure can substitute a host or container monitor in local deployments.
	MemoryPressure                                  func() bool
	BundleSource                                    BundleSource
	Cluster                                         ClusterBackend
	DriverInventory                                 DriverInventory
	DriverConfig                                    json.RawMessage
	EnableEval                                      bool
	HostID                                          string
	JobDir                                          string
	Hosts                                           []string
	Workers, MaxDesktops                            int
	MaxRuntime, IdleTimeout, ReapInterval, LeaseTTL time.Duration
}

type Service struct {
	eval           map[string]*evalSandbox
	cfg            Config
	driver         Driver
	local          *localDriver
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	ready          chan *WorkerLease
	mu             sync.Mutex
	desks          map[string]*desktop
	activeDesktops int
	leases         map[string]*lease
	jobs           *jobJournal
}

type desktop struct {
	ref              Resource
	gate             chan struct{}
	users            int
	active           bool // reserves a slot during provisioning, use and uncertain cleanup
	last             time.Time
	speculativeUntil time.Time // protected by s.mu, never extended by a draft
	speculativeCold  bool      // a paused container still holds the host's RAM
	provisioning     bool
	cleanupPending   bool                 // writes hold the desktop gate and s.mu
	runLeases        map[string]time.Time // protected by s.mu
}

type lease struct {
	session string
	agent   string
	version int
	ref     Resource
	expires time.Time
	control bool
	cancel  context.CancelFunc
}

// Validate verifies configured host membership and worker limits before acquiring resources.
func (cfg Config) Validate() error { return cfg.normalize() }

func (cfg *Config) normalize() error {
	if cfg.HostID == "" {
		return api.ErrInvalid
	}
	if cfg.Workers == 0 {
		cfg.Workers = 2
	}
	if cfg.MaxDesktops == 0 {
		cfg.MaxDesktops = 128
	}
	if cfg.MaxRuntime == 0 {
		cfg.MaxRuntime = time.Minute
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = 15 * time.Minute
	}
	if cfg.ReapInterval == 0 {
		cfg.ReapInterval = 30 * time.Second
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = 2 * time.Minute
	}
	if cfg.Workers < 1 || cfg.Workers > 128 || cfg.MaxDesktops < 1 || cfg.MaxDesktops > 100000 ||
		cfg.MaxRuntime <= 0 || cfg.MaxRuntime > 10*time.Minute || cfg.IdleTimeout <= 0 || cfg.ReapInterval <= 0 || cfg.LeaseTTL <= 0 || cfg.LeaseTTL > 30*time.Minute {
		return api.ErrInvalid
	}
	if len(cfg.Hosts) == 0 {
		cfg.Hosts = []string{cfg.HostID}
	}
	cfg.Hosts = append([]string(nil), cfg.Hosts...)
	sort.Strings(cfg.Hosts)
	found := false
	for i, h := range cfg.Hosts {
		if strings.TrimSpace(h) == "" || (i > 0 && cfg.Hosts[i-1] == h) {
			return api.ErrInvalid
		}
		if h == cfg.HostID {
			found = true
		}
	}
	if !found {
		return api.ErrInvalid
	}
	return nil
}

func New(ctx context.Context, cfg Config, driver Driver) (*Service, error) {
	local := driver != nil && cfg.Cluster == nil
	cluster := cfg.Cluster != nil && driver == nil && !cfg.EnableEval
	if !local && !cluster {
		return nil, api.ErrInvalid
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	jobs, err := openJobJournal(cfg.JobDir, cfg.HostID)
	if err != nil {
		return nil, err
	}
	var localDriverHost *localDriver
	if driver != nil {
		localDriverHost, err = newLocalDriver(ctx, driver, cfg.DriverConfig)
		if err != nil {
			jobs.close()
			return nil, err
		}
		recovery, endRecovery := context.WithTimeout(ctx, 30*time.Second)
		err = localDriverHost.Recover(recovery, cfg.HostID)
		endRecovery()
		if err != nil {
			localDriverHost.close()
			jobs.close()
			return nil, err
		}
	}
	root, cancel := context.WithCancel(ctx)
	s := &Service{cfg: cfg, driver: driver, local: localDriverHost, ctx: root, cancel: cancel, ready: make(chan *WorkerLease), desks: map[string]*desktop{}, leases: map[string]*lease{}, jobs: jobs}
	if cfg.EnableEval {
		s.eval = make(map[string]*evalSandbox)
	}
	if driver != nil {
		for range cfg.Workers {
			s.wg.Add(1)
			go s.slot()
		}
	}
	s.wg.Add(1)
	go s.reaper()
	return s, nil
}

func (s *Service) Close() {
	s.jobs.mu.Lock()
	s.cancel()
	s.jobs.mu.Unlock()
	s.wg.Wait()
	s.reapEval(time.Now(), true)
	if snapshots, ok := s.driver.(interface{ closeSnapshots() }); ok {
		snapshots.closeSnapshots()
	}
	if s.local != nil {
		s.local.close()
	}
	s.jobs.close()
}

func digest(parts ...string) string {
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func freshID() string {
	var b [24]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (s *Service) ref(ctx context.Context, owner api.Scope) (Resource, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return Resource{}, err
	}
	if err := owner.Validate(); err != nil {
		return Resource{}, err
	}
	key := wire.OwnerKey(owner)
	host, err := wire.HomeHost(owner, s.cfg.Hosts)
	if err != nil {
		return Resource{}, err
	}
	if host != s.cfg.HostID {
		return Resource{}, ErrWrongHost
	}
	return Resource{ID: "lamp-pc-" + digest(host, key)[:40], Host: host, OwnerKey: key, Lane: wire.PersonalLane}, nil
}

func (s *Service) deadline(parent context.Context, ms int) (context.Context, func(), error) {
	if ms < 0 || int64(ms) > s.cfg.MaxRuntime.Milliseconds() {
		return nil, nil, api.ErrInvalid
	}
	d := s.cfg.MaxRuntime
	if ms > 0 {
		d = time.Duration(ms) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(parent, d)
	stop := context.AfterFunc(s.ctx, cancel)
	if s.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}, nil
}

func validateRun(q *wire.RunRequest) error {
	if _, _, err := api.NormalizeAgentRef(q.AgentID, q.AgentVersion); err != nil {
		return err
	}
	if err := validateSession(q.SessionID, q.SessionKind, q.SessionTitle); err != nil {
		return err
	}
	if err := q.ValidateBundle(); err != nil {
		return err
	}
	if q.BrowserWorkflow && (!wire.ValidSessionID(q.RunID) || !validJobKey(q.OperationID)) ||
		!q.BrowserWorkflow && q.Path == browserflow.ScriptPath {
		return api.ErrInvalid
	}
	if len(q.Stdin) > 64<<10 || len(q.Args) > 128 {
		return api.ErrInvalid
	}
	for _, a := range q.Args {
		if len(a) > 8192 || strings.ContainsRune(a, 0) {
			return api.ErrInvalid
		}
	}
	if len(q.Stdin) > 0 && !json.Valid(q.Stdin) {
		return api.ErrInvalid
	}
	return nil
}

func (s *Service) Run(parent context.Context, owner api.Scope, q wire.RunRequest) (wire.Result, error) {
	if err := traffic.RequireLive(parent, owner.TenantID, owner.UserID); err != nil {
		return wire.Result{}, err
	}
	if err := owner.Validate(); err != nil {
		return wire.Result{}, err
	}
	if err := validateRun(&q); err != nil {
		return wire.Result{}, err
	}
	if err := defcon.CheckWrite(); err != nil {
		return wire.Result{}, err
	}
	ctx, cancel, err := s.deadline(parent, q.TimeoutMS)
	if err != nil {
		return wire.Result{}, err
	}
	defer cancel()
	if s.cfg.Cluster != nil {
		if _, err := s.ref(ctx, owner); err != nil {
			return wire.Result{}, err
		}
		if q.TimeoutMS == 0 {
			q.TimeoutMS = int(s.cfg.MaxRuntime.Milliseconds())
		}
		key := dispatchID(ctx)
		if q.BrowserWorkflow {
			// Both synchronous retries and journaled dispatches must attach to
			// the same guest job. Guestd also compares the full request hash.
			key = digest("hands-workflow-v1", wire.OwnerKey(owner), q.SessionID, q.RunID, q.OperationID)
		}
		v, err := s.cfg.Cluster.Run(ctx, owner, key, q)
		if err == nil && !validWorkflowReceipt(q, v) {
			return wire.Result{}, errExecutionUnknown
		}
		return v, executionError(err)
	}
	if q.Lane != wire.PersonalLane {
		acquired := telemetry.TimeStage(ctx, q.AgentID, telemetry.StageSandbox)
		w, err := s.Acquire(ctx)
		acquired()
		if err != nil {
			return wire.Result{}, err
		}
		defer w.Release()
		return w.ExecuteScript(ctx, q)
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return wire.Result{}, err
	}
	defer done()
	if err = s.ensure(ctx, d); err != nil {
		return wire.Result{}, err
	}
	result, err := s.local.RunBundle(ctx, d.ref, q, s.cfg.BundleSource)
	if err == nil && !validWorkflowReceipt(q, result) {
		err = errExecutionUnknown
	}
	return result, s.finishOperation(ctx, d, executionError(err))
}

func validWorkflowReceipt(q wire.RunRequest, result wire.Result) bool {
	w := result.Workflow
	if !q.BrowserWorkflow {
		return w == nil
	}
	if w == nil || w.Validate() != nil || w.Digest != q.BundleDigest || w.OperationID != q.OperationID || len(w.Trace) != w.CompletedSteps {
		return false
	}
	if w.CurrentURL != "" {
		u, err := url.Parse(w.CurrentURL)
		if err != nil || !slices.Contains(q.TargetDomains, u.Host) {
			return false
		}
	}
	for i, step := range w.Trace {
		if step.SessionID != q.SessionID || step.RunID != q.RunID ||
			!slices.Contains(q.TargetDomains, step.TargetDomain) || i > 0 && step.Step <= w.Trace[i-1].Step ||
			step.TraceID != browserflow.TraceID(q.RunID, q.SessionID, q.AgentID, q.AgentVersion, step.OperationID) {
			return false
		}
	}
	return result.ExitCode == 0 && w.Outcome == browserflow.FastSuccess ||
		result.ExitCode == browserflow.ExitDOMDrift && w.Outcome == browserflow.DOMDriftFallback
}

type WorkerLease struct {
	s            *Service
	ref          Resource
	done         chan struct{}
	mu           sync.Mutex
	used, closed bool
}

func (s *Service) slot() {
	defer s.wg.Done()
	for s.ctx.Err() == nil {
		if defcon.Current() >= defcon.SafeReadonly {
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		ref := Resource{ID: "lamp-worker-" + freshID(), Host: s.cfg.HostID, Lane: wire.WorkerLane}
		ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
		err := s.local.Warm(ctx, ref)
		cancel()
		if err == nil {
			w := &WorkerLease{s: s, ref: ref, done: make(chan struct{})}
			select {
			case s.ready <- w:
				select {
				case <-w.done:
				case <-s.ctx.Done():
				}
			case <-s.ctx.Done():
			}
		}
		// Never return a used filesystem to another tenant. Retain the slot
		// while retrying cleanup so a broken daemon cannot accumulate workers.
		for {
			cleanup, end := context.WithTimeout(context.Background(), 5*time.Second)
			dropErr := s.local.Remove(cleanup, ref)
			end()
			if dropErr == nil || s.ctx.Err() != nil {
				break
			}
			select {
			case <-s.ctx.Done():
			case <-time.After(time.Second):
			}
		}
		if err != nil {
			select {
			case <-s.ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (s *Service) Acquire(ctx context.Context) (*WorkerLease, error) {
	if err := defcon.CheckWrite(); err != nil {
		return nil, err
	}
	if s.cfg.Cluster != nil {
		return nil, ErrUnavailable
	}
	select {
	case w := <-s.ready:
		if err := defcon.CheckWrite(); err != nil {
			w.Release()
			return nil, err
		}
		return w, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, ErrUnavailable
	}
}

func (w *WorkerLease) ExecuteScript(ctx context.Context, q wire.RunRequest) (wire.Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.used || w.closed {
		return wire.Result{}, api.ErrConflict
	}
	if err := validateRun(&q); err != nil {
		return wire.Result{}, err
	}
	if q.Lane == wire.PersonalLane {
		return wire.Result{}, api.ErrInvalid
	}
	run, cancel, err := w.s.deadline(ctx, q.TimeoutMS)
	if err != nil {
		return wire.Result{}, err
	}
	defer cancel()
	w.used = true
	result, err := w.s.local.RunBundle(run, w.ref, q, w.s.cfg.BundleSource)
	return result, executionError(err)
}

func (w *WorkerLease) Release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.done)
	}
}

func (s *Service) lockDesktop(ctx context.Context, owner api.Scope) (*desktop, func(), error) {
	ref, err := s.ref(ctx, owner)
	if err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	d := s.desks[ref.ID]
	if d == nil {
		d = &desktop{ref: ref, gate: make(chan struct{}, 1), last: time.Now()}
		s.desks[ref.ID] = d
	}
	d.users++
	s.mu.Unlock()
	select {
	case d.gate <- struct{}{}:
	case <-ctx.Done():
		s.mu.Lock()
		s.dropDesktopUserLocked(d)
		s.mu.Unlock()
		return nil, nil, ctx.Err()
	}
	release := func() {
		s.mu.Lock()
		d.last = time.Now()
		d.speculativeUntil = time.Time{}
		d.speculativeCold = false
		s.dropDesktopUserLocked(d)
		<-d.gate
		s.mu.Unlock()
	}
	if err := s.resumeLocalReset(ctx, d); err != nil {
		release()
		return nil, nil, err
	}
	return d, release, nil
}

func (s *Service) dropDesktopUserLocked(d *desktop) {
	d.users--
	if d.users == 0 && !d.active {
		delete(s.desks, d.ref.ID)
	}
}

// The caller holds the desktop gate and has confirmed that the desktop is inactive.
func (s *Service) deactivate(d *desktop) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deactivateLocked(d)
}

func (s *Service) deactivateLocked(d *desktop) {
	if d.active {
		d.active = false
		s.activeDesktops--
	}
	d.cleanupPending = false
	d.speculativeUntil = time.Time{}
	d.speculativeCold = false
}

func (s *Service) Desktop(parent context.Context, owner api.Scope, q wire.DesktopRequest) (wire.DesktopResult, error) {
	switch q.Action {
	case "view", "takeover", "release":
		if !wire.ValidSessionID(q.SessionID) {
			return wire.DesktopResult{}, api.ErrInvalid
		}
		if trusted := requestSession(parent); trusted != "" && trusted != q.SessionID {
			return wire.DesktopResult{}, api.ErrForbidden
		}
	}
	ctx, cancel, err := s.deadline(parent, q.TimeoutMS)
	if err != nil {
		return wire.DesktopResult{}, err
	}
	defer cancel()
	if defcon.Current() >= defcon.SafeReadonly {
		switch q.Action {
		case "status", "release", "pause", "stop", "snapshot", "screenshot", "extract", wire.DesktopSnapshotAction:
		default:
			return wire.DesktopResult{}, fault.Maintenance()
		}
	}
	if s.cfg.Cluster != nil {
		return s.clusterDesktop(ctx, owner, q)
	}
	if q.Action == "status" {
		ref, err := s.ref(ctx, owner)
		if err != nil {
			return wire.DesktopResult{}, err
		}
		out := wire.DesktopResult{SandboxID: ref.ID, HostID: ref.Host}
		s.mu.Lock()
		d := s.desks[ref.ID]
		starting := d != nil && d.provisioning
		if d != nil {
			out.ActiveLeaseCount = s.localLeaseCountLocked(d, time.Now())
		}
		s.mu.Unlock()
		if starting {
			out.State = Provisioning
			return out, nil
		}
		out.State, err = s.local.State(ctx, ref)
		return out, err
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return wire.DesktopResult{}, err
	}
	defer done()
	out := wire.DesktopResult{SandboxID: d.ref.ID, HostID: d.ref.Host}
	switch q.Action {
	case "start":
		err = s.ensure(ctx, d)
	case "stop", "pause":
		if s.hasRunReference(d.ref) {
			return out, api.ErrConflict
		}
		if err := s.revokeIfNoViewer(d.ref.ID); err != nil {
			return out, err
		}
		action := q.Action
		if d.cleanupPending {
			action = "stop"
		}
		err = s.local.Transition(ctx, d.ref, action)
		if err == nil {
			s.deactivate(d)
		}
	case "release":
		err = s.release(d.ref, q.LeaseID, q.SessionID)
	case "view", "takeover":
		if err = s.ensure(ctx, d); err == nil {
			out.LeaseID, out.ExpiresAt, err = s.issue(d.ref, q)
		}
	case "exec", "install", "navigate", "snapshot", "click", "type", "select", "press", "download", "extract", "screenshot", "cdp", "hover", "scroll", wire.DesktopSnapshotAction, wire.DesktopInputAction:
		if err = validateDesktopInput(q); err != nil {
			return out, err
		}
		if err = s.ensure(ctx, d); err == nil {
			var v wire.DesktopResult
			v, err = s.local.Operate(ctx, d.ref, q)
			if err == nil && (q.ValidateTrace(v.Trace) != nil || wire.IsDesktopGUIAction(q.Action) && q.ValidateDesktopGUIResult(v.Data) != nil) {
				err = errExecutionUnknown
			}
			err = s.finishOperation(ctx, d, executionError(err))
			out.Data, out.Result, out.Trace = v.Data, v.Result, v.Trace
		}
	default:
		return out, fmt.Errorf("%w: unknown desktop action", api.ErrInvalid)
	}
	if err == nil {
		out.State, err = s.local.State(ctx, d.ref)
		// The state read is supplementary after a command or browser action.
		// Its failure cannot invalidate an output already returned by the driver.
		if err != nil && (out.Result != nil || len(out.Data) != 0) {
			out.State = ""
			err = nil
		}
	}
	return out, err
}

func (s *Service) clusterDesktop(ctx context.Context, owner api.Scope, q wire.DesktopRequest) (wire.DesktopResult, error) {
	if _, err := s.ref(ctx, owner); err != nil {
		return wire.DesktopResult{}, err
	}
	if q.Action == "status" {
		return s.cfg.Cluster.Desktop(ctx, owner, "", q)
	}
	// The lifecycle manager fences guest operations against pause and eviction.
	// Independent sessions may execute on the same active generation.
	switch q.Action {
	case "exec", "install", "navigate", "snapshot", "click", "type", "select", "press", "download", "extract", "screenshot", "cdp", "hover", "scroll", wire.DesktopSnapshotAction, wire.DesktopInputAction:
		if err := validateDesktopInput(q); err != nil {
			return wire.DesktopResult{}, err
		}
		if q.TimeoutMS == 0 {
			q.TimeoutMS = int(s.cfg.MaxRuntime.Milliseconds())
		}
		out, err := s.cfg.Cluster.Desktop(ctx, owner, dispatchID(ctx), q)
		if err == nil && (q.ValidateTrace(out.Trace) != nil || wire.IsDesktopGUIAction(q.Action) && q.ValidateDesktopGUIResult(out.Data) != nil) {
			return wire.DesktopResult{}, errExecutionUnknown
		}
		if wire.IsJobDesktopAction(q.Action) {
			err = executionError(err)
		}
		return out, err
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return wire.DesktopResult{}, err
	}
	defer done()
	call := q
	if call.TimeoutMS == 0 {
		call.TimeoutMS = int(s.cfg.MaxRuntime.Milliseconds())
	}
	switch q.Action {
	case "view", "takeover":
		call.Action = "start"
	case "release":
		if err = s.release(d.ref, q.LeaseID, q.SessionID); err != nil {
			return wire.DesktopResult{}, err
		}
		call.Action = "status"
	case "stop", "pause":
		if err := s.revokeIfNoViewer(d.ref.ID); err != nil {
			return wire.DesktopResult{}, err
		}
	case "start":
	default:
		return wire.DesktopResult{}, api.ErrInvalid
	}
	out, err := s.cfg.Cluster.Desktop(ctx, owner, dispatchID(ctx), call)
	if err != nil {
		return out, err
	}
	if q.Action == "view" || q.Action == "takeover" {
		out.LeaseID, out.ExpiresAt, err = s.issue(d.ref, q)
	}
	return out, err
}

func validateDesktopInput(q wire.DesktopRequest) error {
	if _, _, err := api.NormalizeAgentRef(q.AgentID, q.AgentVersion); err != nil {
		return err
	}
	if err := validateSession(q.SessionID, q.SessionKind, q.SessionTitle); err != nil {
		return err
	}
	if wire.IsDesktopGUIAction(q.Action) {
		_, err := q.MarshalDesktopGUI()
		return err
	}
	if q.DesktopAction != nil || q.DesktopSnapshot != nil {
		return api.ErrInvalid
	}
	if len(q.Args) > 128 || len(q.Command) > 4096 || len(q.Selector) > 4096 || len(q.Text) > 64<<10 || len(q.URL) > 8192 {
		return api.ErrInvalid
	}
	if wire.IsSemanticAction(q.Action) {
		if q.RunID != "" && (!wire.ValidSessionID(q.RunID) || !validJobKey(q.OperationID)) ||
			q.Method != "" || len(q.Params) != 0 || len(q.Args) != 0 || q.Command != "" || q.LeaseID != "" ||
			q.Action != "navigate" && q.URL != "" || q.Action == "navigate" && q.Selector != "" ||
			q.Action != "select" && q.Action != "type" && q.Action != "press" && q.Text != "" {
			return api.ErrInvalid
		}
	} else if q.RunID != "" || q.OperationID != "" {
		return api.ErrInvalid
	}
	for _, arg := range q.Args {
		if len(arg) > 8192 || strings.ContainsRune(arg, 0) {
			return api.ErrInvalid
		}
	}
	switch q.Action {
	case "exec":
		if q.Command == "" || strings.ContainsRune(q.Command, 0) {
			return api.ErrInvalid
		}
	case "navigate", "snapshot", "click", "type", "select", "press", "download", "extract", "screenshot", "hover", "scroll":
		if err := q.ValidateBrowserTarget(); err != nil {
			return err
		}
	case "cdp":
		switch q.Method {
		case "Accessibility.getFullAXTree", "DOM.getDocument", "Page.getLayoutMetrics", "Page.getNavigationHistory":
		default:
			return api.ErrInvalid
		}
	case "install":
		if len(q.Args) == 0 || len(q.Args) > 32 {
			return api.ErrInvalid
		}
		for _, a := range q.Args {
			if !wire.ValidPackageSpec(a) {
				return api.ErrInvalid
			}
		}
	}
	if q.Action == "navigate" {
		u, e := url.Parse(q.URL)
		if e != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
			return api.ErrInvalid
		}
	}
	return nil
}

func validateSession(id, kind, title string) error {
	if !wire.ValidSessionID(id) || kind != "" && kind != "PRIMARY_DOT" && kind != "TASK_SUBSESSION" ||
		!utf8.ValidString(title) || utf8.RuneCountInString(title) > 255 || strings.ContainsRune(title, 0) {
		return api.ErrInvalid
	}
	return nil
}

func (s *Service) finishOperation(ctx context.Context, d *desktop, err error) error {
	if ctx.Err() == nil {
		return err
	}
	// Explicit run cancellation has a per-job control channel. Even an
	// unconfirmed stop must not shut down the owner's other jobs or viewers.
	if errors.Is(context.Cause(ctx), api.ErrRunCanceled) {
		return err
	}
	// A cancelled Docker CLI alone cannot prove all container processes ended.
	// A shared guest stays HOT for its other holders. Quarantine new guest
	// operations and let the reaper stop the container after the last release.
	s.mu.Lock()
	now := time.Now()
	if s.localLeaseCountLocked(d, now) > 0 {
		d.cleanupPending = true
		s.mu.Unlock()
		if err == nil {
			return nil // The driver has already returned a definitive result.
		}
		return errors.Join(err, ctx.Err())
	}
	s.revokeLocked(d.ref.ID)
	s.mu.Unlock()
	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stopErr := s.local.Transition(cleanup, d.ref, "stop")
	if stopErr == nil {
		s.deactivate(d)
	} else {
		s.mu.Lock()
		d.cleanupPending = true
		s.mu.Unlock()
	}
	if err == nil {
		return nil // The driver confirmed the outcome before cancellation won the race.
	}
	return errors.Join(err, ctx.Err(), stopErr)
}

func (s *Service) ensure(ctx context.Context, d *desktop) (err error) {
	if err := s.reserveDesktop(ctx, d); err != nil {
		return err
	}
	if d.cleanupPending {
		s.mu.Lock()
		held := s.localLeaseCountLocked(d, time.Now()) != 0
		s.mu.Unlock()
		if held {
			return ErrUnavailable
		}
		if err := s.local.Transition(ctx, d.ref, "stop"); err != nil {
			return err
		}
		s.mu.Lock()
		d.cleanupPending = false
		s.mu.Unlock()
	}
	var state string
	if telemetry.Enabled() {
		driver := "unknown"
		switch s.driver.(type) {
		case *Docker:
			driver = "docker"
		case *Mock:
			driver = "mock"
		}
		started := time.Now()
		traced, span := telemetry.Start(ctx, "sandbox.wake", telemetry.SandboxDriver(driver))
		ctx = traced
		defer func() {
			var from string
			switch state {
			case Running:
				from = "HOT"
			case Paused:
				from = "WARM"
			case Stopped:
				from = "COLD"
			}
			if from != "" {
				span.SetAttributes(telemetry.SandboxTier(from))
				telemetry.RecordSandboxWake(ctx, from, driver, time.Since(started))
			}
			telemetry.End(span, err)
		}()
	}
	state, err = s.local.State(ctx, d.ref)
	if err != nil {
		s.reconcileStartFailure(d)
		return err
	}
	if state == Running {
		return nil
	}
	s.mu.Lock()
	d.provisioning = true
	d.speculativeCold = state == Stopped && !d.speculativeUntil.IsZero()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		d.provisioning = false
		s.mu.Unlock()
	}()
	err = s.local.EnsureDesktop(ctx, d.ref)
	if err != nil {
		s.reconcileStartFailure(d)
	}
	return err
}

// The caller's deadline may already have expired while the daemon was starting
// the container. Check its actual state before reusing its slot.
func (s *Service) reconcileStartFailure(d *desktop) {
	check, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state, err := s.local.State(check, d.ref)
	if err == nil && state == Running {
		return
	}
	s.revoke(d.ref.ID)
	if err == nil && (state == Stopped || state == Paused) {
		s.deactivate(d)
		return
	}
	s.mu.Lock()
	d.cleanupPending = true
	s.mu.Unlock()
}
