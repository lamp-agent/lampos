// Package durable schedules checkpointed runs under fenced database leases.
package durable

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

type LeaseStore interface {
	// ClaimRun takes queued work or reclaims an expired lease. An empty queue returns nil, nil.
	ClaimRun(context.Context, string, time.Duration) (*store.Run, error)
	RenewRunLease(context.Context, store.Run, time.Duration) error
	ReleaseRunLease(context.Context, store.Run) error
}

// Liveness publishes short-lived activity hints. Only LeaseStore grants,
// renews or rejects an execution epoch.
type Liveness interface {
	Heartbeat(context.Context, store.Run, time.Duration) error
}

type Config struct {
	Store    LeaseStore
	Liveness Liveness
	// Execute returns the durable state after committing the step. A RUNNING
	// result continues on the same lease. Other states have relinquished it.
	Execute           func(context.Context, store.Run) (store.Run, error)
	BindClaim         func(context.Context, store.Run) (context.Context, func())
	WorkerID          string
	MaxWorkers        int
	MaxCrashTakeovers *int
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	DrainStepTimeout  time.Duration
	Logger            *slog.Logger
}

type Scheduler struct {
	*DrainCoordinator
	cfg  Config
	wake chan struct{}
	done chan struct{}

	mu         sync.Mutex
	started    bool
	workerCtx  context.Context
	interrupt  context.CancelFunc
	releaseErr error
	// Pointer keys identify individual claims, including a later epoch of
	// the same run acquired while an obsolete callback is still unwinding.
	leases map[*store.Run]context.CancelCauseFunc
	forced bool
}

func NewScheduler(cfg Config) (*Scheduler, error) {
	if cfg.MaxCrashTakeovers != nil {
		if err := store.ValidateCrashTakeoverLimit(*cfg.MaxCrashTakeovers); err != nil {
			return nil, err
		}
	}
	if cfg.Store == nil || cfg.Execute == nil {
		return nil, errors.New("durable scheduler requires a lease store and step executor")
	}
	if cfg.WorkerID == "" {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return nil, fmt.Errorf("generate runtime instance identity: %w", err)
		}
		cfg.WorkerID = fmt.Sprintf("runtime-%x", id)
	}
	if strings.TrimSpace(cfg.WorkerID) == "" || len(cfg.WorkerID) > 255 {
		return nil, errors.New("invalid runtime instance identity")
	}
	if cfg.MaxWorkers == 0 {
		cfg.MaxWorkers = 4
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = 15 * time.Second
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = cfg.LeaseTTL / 3
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.DrainStepTimeout == 0 {
		cfg.DrainStepTimeout = 20 * time.Second
	}
	if cfg.MaxWorkers < 1 || cfg.LeaseTTL < time.Millisecond || cfg.HeartbeatInterval <= 0 || cfg.HeartbeatInterval >= cfg.LeaseTTL ||
		cfg.PollInterval <= 0 || cfg.DrainStepTimeout <= 0 {
		return nil, errors.New("invalid durable scheduler capacity or duration")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Scheduler{DrainCoordinator: NewDrainCoordinator(), cfg: cfg, wake: make(chan struct{}, 1), done: make(chan struct{}), leases: make(map[*store.Run]context.CancelCauseFunc)}, nil
}

// InterruptRun is called after the owner-scoped cancellation has committed.
// Other replicas observe the same fence while an in-flight model is streaming.
func (s *Scheduler) InterruptRun(r store.Run) {
	if r.Status != store.RunCanceled {
		return
	}
	s.mu.Lock()
	for claim, interrupt := range s.leases {
		if claim.ID == r.ID && claim.Owner == r.Owner && claim.SessionID == r.SessionID {
			interrupt(api.ErrRunCanceled)
		}
	}
	s.mu.Unlock()
	s.Wake()
}

// Wake avoids polling latency for work submitted on this replica.
func (s *Scheduler) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run starts the claim loop once and waits for all its workers to exit.
// Canceling ctx interrupts the node. Graceful shutdown uses Drain instead.
func (s *Scheduler) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("durable scheduler already started")
	}
	s.started = true
	work, interrupt := context.WithCancel(ctx)
	s.workerCtx = context.WithoutCancel(work)
	s.interrupt = interrupt
	s.mu.Unlock()
	defer close(s.done)
	defer interrupt()
	if s.Draining() {
		return nil
	}

	claims, stopClaims := context.WithCancel(work)
	if s.cfg.MaxCrashTakeovers != nil {
		claims = store.WithMaxCrashTakeovers(claims, *s.cfg.MaxCrashTakeovers)
	}
	stopDrainHook := context.AfterFunc(s.stopped, stopClaims)
	defer stopDrainHook()
	defer stopClaims()
	var workers sync.WaitGroup
	defer workers.Wait()
	slots := make(chan struct{}, s.cfg.MaxWorkers)
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	for claims.Err() == nil && !s.Draining() {
		select {
		case <-claims.Done():
			return ctx.Err()
		case slots <- struct{}{}:
		}
		r, err := s.cfg.Store.ClaimRun(claims, s.cfg.WorkerID, s.cfg.LeaseTTL)
		if err == nil && r != nil {
			claimCtx, interruptClaim := context.WithCancelCause(work)
			s.mu.Lock()
			forced := s.forced
			s.leases[r] = interruptClaim
			s.mu.Unlock()
			workers.Add(1)
			go func(leased *store.Run) {
				defer workers.Done()
				defer interruptClaim(nil)
				defer func() { <-slots }()
				defer func() { s.mu.Lock(); delete(s.leases, leased); s.mu.Unlock() }()
				if forced {
					// A claim may commit just as its query context is canceled.
					// Drain's snapshot did not include this late arrival.
					cleanup, stop := context.WithTimeout(context.WithoutCancel(claimCtx), s.releaseBudget())
					defer stop()
					s.release(cleanup, *leased)
					return
				}
				s.runLease(claimCtx, *leased)
			}(r)
			continue
		}
		<-slots
		if err != nil && claims.Err() == nil {
			s.cfg.Logger.ErrorContext(work, "claim durable run failed", "error_kind", fmt.Sprintf("%T", err))
		}
		select {
		case <-claims.Done():
		case <-s.wake:
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

// Drain waits only through the current step and proactive lease release. At
// the deadline it cancels execution and relinquishes active epochs in parallel,
// including from executors that have yet to observe cancellation.
func (s *Scheduler) Drain(ctx context.Context) error {
	s.BeginDrain()
	s.mu.Lock()
	started, interrupt := s.started, s.interrupt
	s.mu.Unlock()
	if !started {
		return nil
	}
	deadline, cancel := context.WithDeadline(ctx, s.deadline(s.cfg.DrainStepTimeout))
	defer cancel()
	select {
	case <-s.done:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.releaseErr
	case <-deadline.Done():
		s.forceRelease(interrupt)
		return deadline.Err()
	}
}

// Bound cleanup independently from the expired step deadline. If the primary
// is unavailable, its lease clock still fences the old worker after its TTL.
func (s *Scheduler) releaseBudget() time.Duration { return min(s.cfg.LeaseTTL, time.Second) }

func (s *Scheduler) forceRelease(interrupt context.CancelFunc) {
	s.mu.Lock()
	s.forced = true
	workerCtx := s.workerCtx
	leases := make([]store.Run, 0, len(s.leases))
	for r := range s.leases {
		leases = append(leases, *r)
	}
	s.mu.Unlock()
	interrupt()
	ctx, cancel := context.WithTimeout(workerCtx, s.releaseBudget())
	defer cancel()
	done := make(chan struct{}, len(leases))
	for _, r := range leases {
		go func() { s.release(ctx, r); done <- struct{}{} }()
	}
	for range leases {
		select {
		case <-ctx.Done():
			return
		case <-done:
		}
	}
}

// Keep optional network I/O off the authoritative renewal and cancellation
// path. At most one advisory write per running worker can be outstanding.
func (s *Scheduler) publishLiveness(ctx context.Context, run store.Run) {
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			probe, cancel := context.WithTimeout(ctx, min(s.cfg.HeartbeatInterval, 150*time.Millisecond))
			err := s.cfg.Liveness.Heartbeat(probe, run, s.cfg.LeaseTTL)
			cancel()
			if err != nil {
				telemetry.RecordCacheDegraded(ctx, "heartbeat")
			}
		}
	}
}

func (s *Scheduler) runLease(parent context.Context, run store.Run) {
	var executionErr error
	parent, span := StartInvocation(parent, run)
	if run.ParentRunID != "" {
		defer telemetry.TimeStage(parent, run.AgentID(), telemetry.StageTool)()
	}
	defer func() {
		store.RecordTraceUsage(parent, s.cfg.Store, run)
		if span != nil {
			span.SetAttributes(attribute.String("lamp.run_status", string(run.Status)))
			if run.Status == store.RunFailed || run.Status == store.RunQuarantined {
				span.SetStatus(codes.Error, "run_failed")
			}
			telemetry.End(span, executionErr)
		}
	}()
	ctx, cancel := context.WithCancelCause(parent)
	if s.cfg.BindClaim != nil {
		bound, closeClaim := s.cfg.BindClaim(ctx, run)
		ctx = bound
		defer closeClaim()
	}
	renewEvery := s.cfg.HeartbeatInterval
	var active sync.WaitGroup
	if s.cfg.Liveness != nil && renewEvery < s.cfg.LeaseTTL-s.cfg.LeaseTTL/3 {
		// Leave at least a third of the TTL for an authoritative renewal.
		// A cache failure cannot postpone this clock or extend the lease.
		renewEvery = s.cfg.LeaseTTL - s.cfg.LeaseTTL/3
		active.Add(1)
		go func(fence store.Run) {
			defer active.Done()
			s.publishLiveness(ctx, fence)
		}(run)
	}
	active.Add(1)
	go func(fence store.Run) {
		defer active.Done()
		ticker := time.NewTicker(renewEvery)
		defer ticker.Stop()
		var revocations <-chan time.Time
		reader, ok := s.cfg.Store.(interface {
			CheckRunLease(context.Context, store.Run) error
		})
		const cancelPoll = 250 * time.Millisecond
		if ok && renewEvery > cancelPoll {
			check := time.NewTicker(cancelPoll)
			defer check.Stop()
			revocations = check.C
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-revocations:
				probe, finish := context.WithTimeout(ctx, cancelPoll)
				err := reader.CheckRunLease(probe, fence)
				finish()
				if errors.Is(err, store.ErrStaleLeaseFence) {
					cancel(err)
					return
				}
				continue
			case <-ticker.C:
			}
			timeout := min(renewEvery, s.cfg.LeaseTTL-renewEvery)
			probe, finish := context.WithTimeout(ctx, timeout)
			err := s.cfg.Store.RenewRunLease(probe, fence, s.cfg.LeaseTTL)
			finish()
			if err != nil {
				if ctx.Err() == nil && !errors.Is(err, store.ErrStaleLeaseFence) {
					s.cfg.Logger.WarnContext(ctx, "durable lease heartbeat failed", "run_id", fence.ID, "lease_epoch", fence.LeaseEpoch, "error_kind", fmt.Sprintf("%T", err))
				}
				cancel(err)
				return
			}
		}
	}(run)
	defer func() { cancel(nil); active.Wait() }()
	if span != nil {
		RecordInvocation(ctx, run, s.cfg.Store, s.cfg.Logger)
	}
	for ctx.Err() == nil {
		if defcon.Current() >= defcon.SafeReadonly || !s.beginStep() {
			s.release(ctx, run)
			return
		}
		next, err := s.cfg.Execute(ctx, run)
		s.endStep()
		if err != nil {
			executionErr = err
			if errors.Is(err, store.ErrSessionWriteCapacity) && ctx.Err() == nil {
				// The writer was never admitted. Relinquish the lease without
				// counting this as a crash, and cool down this local slot.
				s.release(ctx, run)
				cancel(nil)
				select {
				case <-s.stopped.Done():
				case <-parent.Done():
				case <-time.After(250 * time.Millisecond):
				}
				return
			}
			if ctx.Err() == nil && !errors.Is(err, store.ErrStaleLeaseFence) {
				s.cfg.Logger.ErrorContext(ctx, "durable step did not finish", "run_id", run.ID, "lease_epoch", run.LeaseEpoch, "error_kind", fmt.Sprintf("%T", err))
			}
			// A release leaves the canonical checkpoint intact even if the
			// step's commit acknowledgement was lost.
			if (s.Draining() || errors.Is(err, fault.ErrMaintenance)) && ctx.Err() == nil {
				s.release(ctx, run)
			}
			return
		}
		if next.Status != store.RunRunning {
			run.Status = next.Status
			// This transition may have advanced a session queue, released a
			// child slot or resolved a swarm barrier in the same transaction.
			s.Wake()
			return
		}
		if next.ID != run.ID || next.Owner != run.Owner || next.SessionID != run.SessionID || next.LeaseOwner != run.LeaseOwner ||
			next.LeaseEpoch != run.LeaseEpoch || next.CheckpointStep <= run.CheckpointStep {
			s.cfg.Logger.ErrorContext(ctx, "invalid durable checkpoint advancement", "run_id", run.ID, "lease_epoch", run.LeaseEpoch)
			return
		}
		run = next
	}
}

func (s *Scheduler) release(ctx context.Context, run store.Run) {
	call, cancel := context.WithTimeout(ctx, s.cfg.LeaseTTL)
	defer cancel()
	err := s.cfg.Store.ReleaseRunLease(call, run)
	if err != nil && !errors.Is(err, store.ErrStaleLeaseFence) {
		s.cfg.Logger.ErrorContext(ctx, "release durable run on drain failed", "run_id", run.ID, "lease_epoch", run.LeaseEpoch, "error_kind", fmt.Sprintf("%T", err))
		s.mu.Lock()
		if s.releaseErr == nil {
			s.releaseErr = fmt.Errorf("release run %s: %w", run.ID, err)
		}
		s.mu.Unlock()
	}
}
