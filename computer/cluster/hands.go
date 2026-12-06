// Package cluster connects the authorized Hands surface to scheduled guests.
package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type GuestNodes interface {
	Guest(context.Context, drivers.Spec) (*guestd.Client, error)
	WorkerGuest(context.Context, scheduler.Worker) (*guestd.Client, error)
	EnsureSkillBundle(context.Context, drivers.Spec, string) error
	EnsureWorkerSkillBundle(context.Context, scheduler.Worker, string) error
}

type WorkerPool interface {
	Acquire(context.Context, api.Scope, string) (scheduler.Worker, error)
	Finish(context.Context, api.Scope, string) error
	Renew(context.Context, api.Scope, string, string) error
	RenewalInterval() time.Duration
}

type Hands struct {
	Manager *lifecycle.Manager
	Nodes   GuestNodes
	Pool    WorkerPool
}

var _ hands.ClusterBackend = (*Hands)(nil)

func placementErr(err error) error {
	if errors.Is(err, scheduler.ErrCapacity) {
		return errors.Join(hands.ErrCapacity, err)
	}
	if errors.Is(err, lifecycle.ErrBusy) {
		return errors.Join(api.ErrConflict, err)
	}
	return err
}

func (h *Hands) visit(ctx context.Context, owner api.Scope, fn func(context.Context, drivers.Spec, *guestd.Client) error) error {
	return h.visitWorkspace(ctx, owner, false, fn)
}
func (h *Hands) visitWorkspace(ctx context.Context, owner api.Scope, idle bool, fn func(context.Context, drivers.Spec, *guestd.Client) error) error {
	begun, completed := false, false
	visit := h.Manager.WithActive
	if idle {
		visit = h.Manager.WithIdleActive
	}
	err := visit(ctx, owner, func(ctx context.Context, spec drivers.Spec) error {
		if spec.Owner != owner || spec.SandboxID != wire.OwnerKey(owner) {
			return api.ErrForbidden
		}
		client, err := h.Nodes.Guest(ctx, spec)
		if err != nil {
			return err
		}
		defer client.Close()
		begun = true
		err = fn(ctx, spec, client)
		completed = err == nil
		return err
	})
	// A supplementary last-activity write can fail after a definitive result.
	if completed {
		return nil
	}
	if err != nil && !begun {
		return hands.BeforeDispatch(placementErr(err))
	}
	return err
}

func (h *Hands) Run(ctx context.Context, owner api.Scope, key string, q wire.RunRequest) (wire.Result, error) {
	var out wire.Result
	if owner.Validate() != nil || key == "" || h.Nodes == nil || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 || !wire.ValidSessionID(q.SessionID) {
		return out, api.ErrInvalid
	}
	if err := q.ValidateBundle(); err != nil {
		return out, err
	}
	req := guestd.ExecRequest{
		RunID: q.RunID, OperationID: q.OperationID, BrowserWorkflow: q.BrowserWorkflow, TargetDomains: q.TargetDomains,
		Key: key, TimeoutMS: q.TimeoutMS, Stdin: q.Stdin, SessionID: q.SessionID, SessionKind: q.SessionKind,
		SessionTitle: q.SessionTitle, AgentID: q.AgentID, AgentVersion: q.AgentVersion,
		Skill: &guestd.BundleCommand{Digest: q.BundleDigest, Name: q.Skill, Path: q.Path, Args: q.Args, Env: q.Env},
	}
	if q.Lane == wire.PersonalLane {
		if h.Manager == nil {
			return out, hands.ErrUnavailable
		}
		err := h.visit(ctx, owner, func(ctx context.Context, spec drivers.Spec, c *guestd.Client) error {
			// A restored guest can retain a completed job even when its
			// bundle directory is empty. Read a matching result before fetching.
			job, err := matchingGuestJob(ctx, c, req)
			if err == nil {
				out, err = resumeGuest(ctx, c, req, job)
				return err
			}
			if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if err := h.Nodes.EnsureSkillBundle(ctx, spec, q.BundleDigest); err != nil {
				return hands.BeforeDispatch(err)
			}
			out, err = execGuest(ctx, c, req)
			return err
		})
		return out, err
	}
	if h.Pool == nil {
		return out, api.ErrInvalid
	}
	acquired := telemetry.TimeStage(ctx, q.AgentID, telemetry.StageSandbox)
	worker, err := h.Pool.Acquire(ctx, owner, key)
	acquired()
	if errors.Is(err, scheduler.ErrReleased) {
		return out, errors.New("previous worker execution outcome unknown")
	}
	if err != nil {
		return out, hands.BeforeDispatch(placementErr(err))
	}
	defer func() {
		// An observer can arrive before the acquiring controller has even
		// submitted its command. Only the original worker lease holder may
		// retire it; a vanished holder is collected by the fleet's expiry.
		if worker.Replayed {
			return
		}
		retire := func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			finish := h.Pool.Finish
			if fleet, ok := h.Pool.(interface {
				QueueRetirement(context.Context, api.Scope, string) error
			}); ok {
				finish = fleet.QueueRetirement
			}
			if err := finish(cleanup, owner, key); err != nil {
				// The durable fleet lease retains the disposal obligation.
				slog.Warn("single-use worker retirement pending", "node_id", worker.NodeID)
			}
		}
		if !hands.AfterJobReceipt(ctx, retire) {
			retire() // A synchronous Run has no outer Hands job receipt.
		}
	}()
	if worker.OperationID != key || worker.ID == "" || worker.NodeID == "" {
		return out, api.ErrForbidden
	}
	period := h.Pool.RenewalInterval()
	if period <= 0 {
		return out, api.ErrInvalid
	}
	live, cancel := context.WithCancelCause(ctx)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-live.Done():
				return
			case <-ticker.C:
				probe, end := context.WithTimeout(live, period)
				err := h.Pool.Renew(probe, owner, key, worker.ID)
				end()
				if err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	defer func() { cancel(nil); <-renewed }()
	client, err := h.Nodes.WorkerGuest(live, worker)
	if err != nil {
		if worker.Replayed {
			return out, errors.New("previous worker guest unavailable")
		}
		return out, hands.BeforeDispatch(err)
	}
	defer client.Close()
	if worker.Replayed {
		// A previous controller claimed this immutable worker. Reconnect only
		// to a guest receipt already present on it.
		job, err := matchingGuestJob(live, client, req)
		if err != nil {
			return out, errors.New("previous guest dispatch outcome unknown")
		}
		return resumeGuest(live, client, req, job)
	}
	if err := h.Nodes.EnsureWorkerSkillBundle(live, worker, q.BundleDigest); err != nil {
		return out, hands.BeforeDispatch(err)
	}
	return execGuest(live, client, req)
}

func matchingGuestJob(ctx context.Context, c *guestd.Client, q guestd.ExecRequest) (guestd.JobReceipt, error) {
	job, err := c.GetJob(ctx, guestd.JobID(q.Key))
	if err == nil && (job.ID != guestd.JobID(q.Key) || !guestd.MatchesJobRequest(q, job.RequestHash)) {
		err = errors.New("guest receipt does not establish the requested execution")
	}
	return job, err
}

func resumeGuest(ctx context.Context, c *guestd.Client, q guestd.ExecRequest, job guestd.JobReceipt) (result wire.Result, err error) {
	defer func() { result, err = reconcileGuestCancellation(ctx, c, q, result, err) }()
	return readGuestResult(ctx, c, job)
}

func execGuest(ctx context.Context, c *guestd.Client, q guestd.ExecRequest) (result wire.Result, err error) {
	defer func() { result, err = reconcileGuestCancellation(ctx, c, q, result, err) }()
	job, err := c.AttachOrStartJob(ctx, q)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, api.ErrInvalid) && !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrConflict) && !errors.Is(err, guestd.ErrJobCapacity) {
			// The initial response may have disappeared after the guest durably
			// accepted the request. Look up exactly that job on this same guest.
			if known, lookupErr := matchingGuestJob(ctx, c, q); lookupErr == nil {
				return readGuestResult(ctx, c, known)
			}
		}
		if errors.Is(err, guestd.ErrJobCapacity) {
			return result, errors.Join(hands.ErrCapacity, err)
		}
		return result, err
	}
	if job.ID != guestd.JobID(q.Key) {
		return result, errors.New("guest returned an unrelated execution receipt")
	}
	return readGuestResult(ctx, c, job)
}

func reconcileGuestCancellation(ctx context.Context, c *guestd.Client, q guestd.ExecRequest, result wire.Result, runErr error) (wire.Result, error) {
	if runErr == nil || !errors.Is(context.Cause(ctx), api.ErrRunCanceled) {
		return result, runErr
	}
	// Keep this authenticated guest connection and its placement pinned until
	// the job is stopped. An ordinary stream disconnect must leave it attachable.
	deadline := time.Duration(q.TimeoutMS) * time.Millisecond
	if deadline <= 0 {
		deadline = time.Minute
	}
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), deadline+time.Second)
	defer stop()
	req := guestd.CancelJobRequest{ID: guestd.JobID(q.Key), RequestHash: guestd.JobRequestHash(q)}
	for {
		probe, end := context.WithTimeout(cleanup, 2*time.Second)
		receipt, err := c.CancelJob(probe, req)
		end()
		if err == nil {
			if receipt.ID != req.ID || receipt.RequestHash != req.RequestHash {
				return wire.Result{}, errors.Join(hands.ErrCancellationUnconfirmed, api.ErrConflict)
			}
			switch receipt.Status {
			case "CANCELED":
				return wire.Result{}, api.ErrRunCanceled
			case "SUCCEEDED", "FAILED":
				return readGuestResult(cleanup, c, receipt)
			case "UNKNOWN":
				return wire.Result{}, hands.ErrCancellationUnconfirmed
			}
		}
		if errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrConflict) {
			return wire.Result{}, errors.Join(hands.ErrCancellationUnconfirmed, err)
		}
		select {
		case <-cleanup.Done():
			return wire.Result{}, errors.Join(hands.ErrCancellationUnconfirmed, cleanup.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func readGuestResult(ctx context.Context, c *guestd.Client, job guestd.JobReceipt) (wire.Result, error) {
	var result wire.Result
	var stdout, stderr bytes.Buffer
	var cursor int64
	copyEvent := func(e guestd.Event) error {
		if e.Receipt != nil {
			if e.Receipt.ID != job.ID || e.Stream != "exit" {
				return errors.New("invalid guest terminal receipt")
			}
			job = *e.Receipt
		} else {
			dst := &stdout
			switch e.Stream {
			case "stdout":
			case "stderr":
				dst = &stderr
			default:
				return errors.New("invalid guest output stream")
			}
			n := min(len(e.Data), (64<<10)-dst.Len())
			_, _ = dst.Write(e.Data[:n])
			if n != len(e.Data) {
				result.Truncated = true
			}
		}
		cursor = e.Seq
		return nil
	}
	err := c.StreamJob(ctx, job.ID, cursor, copyEvent)
	if err != nil && ctx.Err() == nil {
		// A lost stream can resume from the last complete output frame.
		err = c.StreamJob(ctx, job.ID, cursor, copyEvent)
	}
	if err != nil {
		return result, err
	}
	if job.ExitCode == nil || job.Status != "SUCCEEDED" && job.Status != "FAILED" || (job.Status == "SUCCEEDED") != (*job.ExitCode == 0) {
		return result, errors.New("guest execution outcome unknown")
	}
	result.Stdout, result.Stderr = stdout.String(), stderr.String()
	result.ExitCode = *job.ExitCode
	result.Workflow = job.Workflow
	result.Truncated = result.Truncated || job.Truncated
	return result, nil
}

func (h *Hands) status(ctx context.Context, owner api.Scope) (wire.DesktopResult, error) {
	out := wire.DesktopResult{SandboxID: wire.OwnerKey(owner), State: hands.Stopped}
	r, err := h.Manager.Get(ctx, owner)
	if errors.Is(err, lifecycle.ErrNotFound) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if r.Owner != owner || r.SandboxID != out.SandboxID {
		return out, api.ErrForbidden
	}
	out.HostID = r.Current.NodeID
	out.ActiveLeaseCount = r.ActiveLeaseCount
	switch {
	case r.Phase != "":
		out.State = hands.Provisioning
	case r.Tier == lifecycle.Hot:
		out.State = hands.Running
	case r.Tier == lifecycle.Warm:
		out.State = hands.Paused
	case r.Tier == lifecycle.Cold:
	default:
		return out, api.ErrConflict
	}
	return out, nil
}

func (h *Hands) Desktop(ctx context.Context, owner api.Scope, key string, q wire.DesktopRequest) (wire.DesktopResult, error) {
	var out wire.DesktopResult
	if h.Manager == nil || h.Nodes == nil || owner.Validate() != nil || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 {
		return out, api.ErrInvalid
	}
	switch q.Action {
	case "status":
		return h.status(ctx, owner)
	case "start":
		spec, err := h.Manager.Wake(ctx, owner)
		if err != nil {
			return out, placementErr(err)
		}
		return wire.DesktopResult{SandboxID: spec.SandboxID, HostID: spec.NodeID, State: hands.Running}, nil
	case "pause", "stop":
		action := h.Manager.Pause
		if q.Action == "stop" {
			action = h.Manager.Evict
		}
		if err := action(ctx, owner); err != nil {
			return out, placementErr(err)
		}
		return h.status(ctx, owner)
	case "exec", "install", "navigate", "snapshot", "click", "type", "select", "press", "download", "extract", "screenshot", "cdp", "hover", "scroll", wire.DesktopSnapshotAction, wire.DesktopInputAction:
		if !wire.ValidSessionID(q.SessionID) {
			return out, api.ErrInvalid
		}
	default:
		return out, api.ErrInvalid
	}
	err := h.visit(ctx, owner, func(ctx context.Context, spec drivers.Spec, c *guestd.Client) error {
		out = wire.DesktopResult{SandboxID: spec.SandboxID, HostID: spec.NodeID, State: hands.Running}
		var argv []string
		switch q.Action {
		case "exec":
			argv = append([]string{q.Command}, q.Args...)
		case "install":
			for _, p := range q.Args {
				if !wire.ValidPackageSpec(p) {
					return api.ErrInvalid
				}
			}
			argv = append([]string{"python3", "-m", "pip", "install", "--no-input", "--target", hands.Workspace + "/env/python"}, q.Args...)
		case wire.DesktopSnapshotAction, wire.DesktopInputAction:
			data, err := c.DesktopGUI(ctx, q)
			out.Data = data
			return err
		default:
			receipt, err := c.BrowserAction(ctx, q)
			if err == nil {
				out.Data, out.Trace = receipt.Data, receipt.Trace
			}
			return err
		}
		result, err := execGuest(ctx, c, guestd.ExecRequest{Key: key, Argv: argv, TimeoutMS: q.TimeoutMS, AgentID: q.AgentID, AgentVersion: q.AgentVersion,
			SessionID: q.SessionID, SessionKind: q.SessionKind, SessionTitle: q.SessionTitle})
		if err == nil {
			out.Result = &result
		}
		return err
	})
	return out, err
}

type guestStream struct {
	io.ReadWriteCloser
	once sync.Once
	done chan struct{}
	err  error
}

func (g *guestStream) Close() error {
	g.once.Do(func() { g.err = g.ReadWriteCloser.Close(); close(g.done) })
	return g.err
}

func (h *Hands) Stream(ctx context.Context, owner api.Scope, control bool) (io.ReadWriteCloser, error) {
	return h.streamGuest(ctx, owner, func(ctx context.Context, c *guestd.Client) (io.ReadWriteCloser, error) {
		return c.StreamDesktop(ctx, control)
	})
}

func (h *Hands) ProxyLocalPort(ctx context.Context, owner api.Scope, port int) (io.ReadWriteCloser, error) {
	if !wire.ValidPreviewPort(port) {
		return nil, api.ErrForbidden
	}
	return h.streamGuest(ctx, owner, func(ctx context.Context, c *guestd.Client) (io.ReadWriteCloser, error) {
		return c.ProxyLocalPort(ctx, port)
	})
}

func (h *Hands) PreviewPorts(ctx context.Context, owner api.Scope, port int) ([]int, error) {
	if h.Manager == nil || h.Nodes == nil || owner.Validate() != nil || port != 0 && !wire.ValidPreviewPort(port) {
		return nil, api.ErrInvalid
	}
	var ports []int
	err := h.visit(ctx, owner, func(ctx context.Context, _ drivers.Spec, c *guestd.Client) error {
		var err error
		ports, err = c.PreviewPorts(ctx, port)
		return err
	})
	return ports, err
}

func (h *Hands) WorkspaceSnapshot(ctx context.Context, owner api.Scope, q wire.SnapshotRequest, recheck func(context.Context) error) (wire.SnapshotResult, error) {
	var out wire.SnapshotResult
	if h.Manager == nil || h.Nodes == nil || recheck == nil || owner.Validate() != nil {
		return out, api.ErrInvalid
	}
	if err := q.Validate(); err != nil {
		return out, err
	}
	err := h.visitWorkspace(ctx, owner, q.Action == "restore" || q.Action == "clone", func(ctx context.Context, _ drivers.Spec, c *guestd.Client) error {
		if err := recheck(ctx); err != nil {
			return err
		}
		var err error
		out, err = c.WorkspaceSnapshot(ctx, q)
		return err
	})
	return out, err
}

func (h *Hands) streamGuest(ctx context.Context, owner api.Scope, open func(context.Context, *guestd.Client) (io.ReadWriteCloser, error)) (io.ReadWriteCloser, error) {
	if h.Manager == nil || h.Nodes == nil || owner.Validate() != nil {
		return nil, api.ErrInvalid
	}
	type opened struct {
		s   *guestStream
		err error
	}
	ready := make(chan opened, 1)
	go func() {
		started := false
		err := h.visit(ctx, owner, func(ctx context.Context, _ drivers.Spec, c *guestd.Client) error {
			up, err := open(ctx, c)
			if err != nil {
				return err
			}
			stream := &guestStream{ReadWriteCloser: up, done: make(chan struct{})}
			defer stream.Close()
			ready <- opened{s: stream}
			started = true
			select {
			case <-stream.done:
			case <-ctx.Done():
			}
			return nil
		})
		if !started {
			ready <- opened{err: err}
		}
	}()
	select {
	case result := <-ready:
		if result.err != nil {
			return nil, result.err
		}
		return result.s, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
