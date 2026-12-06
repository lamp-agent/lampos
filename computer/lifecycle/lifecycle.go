// Package lifecycle coordinates personal sandbox placement and recoverable tier changes.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type Tier string

const (
	Hot  Tier = "HOT"
	Warm Tier = "WARM"
	Cold Tier = "COLD"
)
const (
	waking    = "waking"
	pausing   = "pausing"
	evicting  = "evicting"
	resetting = "resetting"
)

var ErrNotFound = errors.New("sandbox does not exist")
var ErrBusy = errors.New("sandbox is active")
var errNeedsWake = errors.New("sandbox needs wake")

type Instance struct {
	NodeID      string `json:"node_id"`
	Generation  uint64 `json:"generation"`
	Reservation string `json:"reservation,omitempty"`
}

type Record struct {
	Owner            api.Scope                    `json:"owner"`
	SandboxID        string                       `json:"sandbox_id"`
	ActiveLeaseCount int                          `json:"active_lease_count,omitempty"`
	Tier             Tier                         `json:"tier"`
	Fence            uint64                       `json:"fence"`
	LastGeneration   uint64                       `json:"last_generation"`
	Current          Instance                     `json:"current"`
	Security         security.SandboxSecuritySpec `json:"security"`
	Snapshot         *snapshot.Ref                `json:"snapshot,omitempty"`
	LastActivity     time.Time                    `json:"last_activity"`
	WarmAt           time.Time                    `json:"warm_at,omitempty"`
	NextCheck        time.Time                    `json:"next_check,omitempty"`
	SpeculativeUntil time.Time                    `json:"speculative_until,omitzero"`
	SpeculativeCold  bool                         `json:"speculative_cold,omitempty"`
	Phase            string                       `json:"phase,omitempty"`
	Target           Instance                     `json:"target"`
	// A failed local resume requires a fresh restored generation. Keep the
	// source cache until that replacement is verified and durably published.
	RestoreBackup bool `json:"restore_backup,omitempty"`
	// These obligations survive lost RPC replies and a controller restart.
	Retired      []Instance `json:"retired,omitempty"`
	Releases     []string   `json:"releases,omitempty"`
	ArchiveEpoch uint64     `json:"archive_epoch,omitempty"`
	PendingReset string     `json:"pending_reset,omitempty"`
}

func (r Record) spec(i Instance) drivers.Spec {
	return drivers.Spec{Owner: r.Owner, SandboxID: r.SandboxID, NodeID: i.NodeID, Generation: i.Generation, Fence: r.Fence, Security: r.Security, ArchiveEpoch: r.ArchiveEpoch}
}

// Earlier controllers exposed COLD before retiring the last generation. Their
// existing GC obligations provide enough information to resume that journal.
func (r *Record) restorePhase() {
	if r.Phase != "" {
		return
	}
	if r.PendingReset != "" {
		r.Phase = resetting
		return
	}
	if r.Tier == Cold && (len(r.Retired) != 0 || len(r.Releases) != 0) {
		r.Tier, r.Phase = Warm, evicting
	}
}

type Nodes interface {
	Boot(context.Context, drivers.Spec, *snapshot.Ref) error
	Resume(context.Context, drivers.Spec) error
	Pause(context.Context, drivers.Spec) error
	Backup(context.Context, drivers.Spec) (snapshot.Ref, error)
	Destroy(context.Context, drivers.Spec) error
	Activity(context.Context, drivers.Spec) (drivers.Activity, error)
}

type Access uint8

const (
	Shared Access = iota
	Exclusive
	TryExclusive
)

type Session interface {
	Load(context.Context) (Record, error)
	Save(context.Context, Record) error
	Touch(context.Context, time.Time) error
	ResetCompleted(context.Context, string) (bool, error)
	CommitReset(context.Context, Record, string) error
}

type Repository interface {
	// Read returns a committed metadata snapshot without admitting a guest visit.
	Read(context.Context, api.Scope) (Record, error)
	// Save commits before returning. An exclusive lock holds across successive
	// commits and RPC calls; shared users retain the lock for their whole visit.
	WithSandbox(context.Context, api.Scope, Access, func(context.Context, Session) error) error
	// RunLease stores the epoch-scoped reference between guest operations.
	RunLease(context.Context, api.Scope, string, wire.SandboxLeaseRequest, time.Time) error
	Candidates(ctx context.Context, now, hotBefore, warmBefore time.Time, limit int) ([]api.Scope, error)
	WarmOnNode(ctx context.Context, node string, now time.Time, limit int) ([]api.Scope, error)
}

type Config struct {
	Repository                       Repository
	Allocator                        scheduler.Allocator
	Nodes                            Nodes
	DriverForNode                    func(string) string
	Security                         security.SandboxSecuritySpec
	WarmIdleTimeout, ColdIdleTimeout time.Duration
	Now                              func() time.Time
	BatchSize                        int
}
type Manager struct{ cfg Config }

func New(c Config) (*Manager, error) {
	if c.Repository == nil || c.Allocator == nil || c.Nodes == nil {
		return nil, api.ErrInvalid
	}
	var err error
	c.Security, err = c.Security.Normalize()
	if err != nil {
		return nil, err
	}
	if c.WarmIdleTimeout == 0 {
		c.WarmIdleTimeout = 10 * time.Minute
	}
	if c.ColdIdleTimeout == 0 {
		c.ColdIdleTimeout = time.Hour
	}
	if c.BatchSize == 0 {
		c.BatchSize = 256
	}
	if c.WarmIdleTimeout < 0 || c.ColdIdleTimeout < 0 || c.BatchSize < 1 || c.BatchSize > 4096 {
		return nil, api.ErrInvalid
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return &Manager{c}, nil
}

func (m *Manager) Get(ctx context.Context, o api.Scope) (Record, error) {
	if err := traffic.RequireLive(ctx, o.TenantID, o.UserID); err != nil {
		return Record{}, err
	}
	return m.cfg.Repository.Read(ctx, o)
}

// WithActive holds the shared owner lock through the last byte of stream or
// command. Other clients may use the same hot guest concurrently.
func (m *Manager) WithActive(ctx context.Context, o api.Scope, fn func(context.Context, drivers.Spec) error) error {
	return m.withActive(ctx, o, Shared, fn)
}

// WithIdleActive holds the exclusive placement lock and rejects other active
// visitors or run leases while a host-side workspace operation mutates files.
func (m *Manager) WithIdleActive(ctx context.Context, o api.Scope, fn func(context.Context, drivers.Spec) error) error {
	return m.withActive(ctx, o, TryExclusive, fn)
}

func (m *Manager) withActive(ctx context.Context, o api.Scope, access Access, fn func(context.Context, drivers.Spec) error) error {
	if err := traffic.RequireLive(ctx, o.TenantID, o.UserID); err != nil {
		return err
	}
	if fn == nil {
		return api.ErrInvalid
	}
	for {
		err := m.cfg.Repository.WithSandbox(ctx, o, access, func(ctx context.Context, s Session) error {
			r, err := s.Load(ctx)
			if errors.Is(err, ErrNotFound) {
				return errNeedsWake
			}
			if err != nil {
				return err
			}
			if r.PendingReset != "" {
				return api.ErrConflict
			}
			if access == TryExclusive && r.ActiveLeaseCount > 0 {
				return ErrBusy
			}
			if r.Tier != Hot || r.Phase != "" {
				return errNeedsWake
			}
			if err = s.Touch(ctx, m.cfg.Now()); err != nil {
				return err
			}
			runErr := fn(ctx, r.spec(r.Current))
			end, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			return errors.Join(runErr, s.Touch(end, m.cfg.Now()))
		})
		if !errors.Is(err, errNeedsWake) {
			return err
		}
		if _, err := m.Wake(ctx, o); err != nil {
			return err
		}
	}
}

func (m *Manager) Wake(ctx context.Context, o api.Scope) (out drivers.Spec, err error) {
	if err := traffic.RequireLive(ctx, o.TenantID, o.UserID); err != nil {
		return out, err
	}
	var from Tier
	if telemetry.Enabled() {
		started := time.Now()
		traced, span := telemetry.Start(ctx, "sandbox.wake")
		ctx = traced
		defer func() {
			if from != "" {
				driver := "unknown"
				if m.cfg.DriverForNode != nil && out.NodeID != "" {
					driver = m.cfg.DriverForNode(out.NodeID)
				}
				span.SetAttributes(telemetry.SandboxTier(string(from)), telemetry.SandboxDriver(driver))
				telemetry.RecordSandboxWake(ctx, string(from), driver, time.Since(started))
			}
			telemetry.End(span, err)
		}()
	}
	// A hot guest may already have long-running interactive streams. Merely
	// obtaining its current route never needs to wait for them to finish.
	for {
		err = m.cfg.Repository.WithSandbox(ctx, o, Shared, func(ctx context.Context, s Session) error {
			r, err := s.Load(ctx)
			// Keep the original tier across placement lock retries.
			if from == "" {
				from = r.Tier
				if errors.Is(err, ErrNotFound) {
					from = Cold
				}
			}
			if errors.Is(err, ErrNotFound) {
				return errNeedsWake
			}
			if err != nil {
				return err
			}
			if r.PendingReset != "" {
				return api.ErrConflict
			}
			if r.Tier != Hot || r.Phase != "" {
				return errNeedsWake
			}
			out = r.spec(r.Current)
			return s.Touch(ctx, m.cfg.Now())
		})
		if !errors.Is(err, errNeedsWake) {
			return out, err
		}
		out, err = m.wakeExclusive(ctx, o)
		if !errors.Is(err, ErrBusy) {
			return out, err
		}
		// A concurrent wake can already have published HOT and admitted a long
		// visit. Recheck shared admission before waiting for another transition.
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (m *Manager) wakeExclusive(ctx context.Context, o api.Scope) (out drivers.Spec, err error) {
	err = m.cfg.Repository.WithSandbox(ctx, o, TryExclusive, func(ctx context.Context, s Session) error {
		r, err := s.Load(ctx)
		if errors.Is(err, ErrNotFound) {
			r = Record{Owner: o, SandboxID: wire.OwnerKey(o), Tier: Cold, Security: m.cfg.Security, LastActivity: m.cfg.Now()}
		} else if err != nil {
			return err
		}
		if r.PendingReset != "" {
			return api.ErrConflict
		}
		if r.Phase == evicting {
			if err := m.finishEviction(ctx, s, &r); err != nil {
				return err
			}
		}
		if r.Phase == pausing {
			if err = m.pause(ctx, s, &r); err != nil {
				return err
			}
		}
		// A real request can take over an unfinished speculative boot without
		// inheriting its low priority or its early expiry.
		r.clearSpeculation()
		if r.Tier != Hot || r.Phase == waking {
			if err = m.wake(ctx, s, &r); err != nil {
				return err
			}
		}
		if err = s.Touch(ctx, m.cfg.Now()); err != nil {
			return err
		}
		out = r.spec(r.Current)
		return nil
	})
	return
}

func (m *Manager) wake(ctx context.Context, s Session, r *Record) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	if !r.SpeculativeUntil.IsZero() {
		ctx = scheduler.WithSpeculation(ctx)
	}
	if r.Phase != waking {
		if len(r.Retired) >= 64 {
			if err := m.cleanup(ctx, s, r); err != nil {
				return err
			}
		}
		if r.Fence >= 1<<63-1 || r.LastGeneration >= 1<<63-1 {
			return api.ErrConflict
		}
		r.Fence++
		r.Phase = waking
		local := false
		if r.Tier == Warm && !r.RestoreBackup && r.Current.Reservation != "" {
			var err error
			local, err = m.cfg.Allocator.CanResume(ctx, r.Owner, r.SandboxID, r.Current.Reservation)
			if err != nil {
				return err
			}
		}
		if local {
			r.Target = r.Current
		} else {
			r.LastGeneration++
			r.Target = Instance{Generation: r.LastGeneration, Reservation: fmt.Sprintf("wake-%d", r.Fence)}
		}
		if err := s.Save(ctx, *r); err != nil {
			return err
		}
	}
	if r.Target.NodeID == "" {
		// The local cache can consume workspace storage plus a full RAM image.
		// Account for both before booting, even when this driver only pauses.
		p, err := m.cfg.Allocator.Reserve(ctx, scheduler.Request{Owner: r.Owner, SandboxID: r.SandboxID, OperationID: r.Target.Reservation, AvoidNode: r.Current.NodeID, Resources: scheduler.Resources{CPUMillis: int64(r.Security.CPUMilli), MemoryBytes: int64(r.Security.MemoryMB) << 20, DiskBytes: (int64(r.Security.DiskQuotaMB) + int64(r.Security.MemoryMB)) << 20}})
		if err != nil {
			if !r.SpeculativeUntil.IsZero() && errors.Is(err, scheduler.ErrCapacity) {
				// Capacity refusal has no committed reservation. Never leave a
				// speculative wake behind for a future reaper to admit as real.
				r.Target, r.Phase = Instance{}, ""
				r.clearSpeculation()
				if saveErr := s.Save(ctx, *r); saveErr != nil {
					return saveErr
				}
			}
			return err
		}
		r.Target.NodeID = p.NodeID
		if err = s.Save(ctx, *r); err != nil {
			return err
		}
	}
	target := r.spec(r.Target)
	local := r.Tier == Warm && r.Target.Generation == r.Current.Generation && r.Target.NodeID == r.Current.NodeID
	var err error
	if local {
		err = m.cfg.Nodes.Resume(ctx, target)
	} else {
		err = m.cfg.Nodes.Boot(ctx, target, r.Snapshot)
	}
	if err != nil {
		if !r.SpeculativeUntil.IsZero() && local {
			// An ambiguous resume may already be running. Keep the fenced
			// intent until the reaper reconciles it or a real visit adopts it.
			return err
		}
		// The boot may have succeeded after the transport stopped waiting.
		// No route was published to this target. The previous immutable
		// backup is authoritative for the next allocation.
		if local {
			// The resume reply is ambiguous. This reservation protects the
			// possibly running original until replacement or verified pause.
			r.Current.Reservation = r.Target.Reservation
			r.RestoreBackup = true
		} else {
			m.retire(r, r.Target)
			if r.Tier == Warm {
				r.RestoreBackup = true
			}
		}
		r.Target, r.Phase = Instance{}, ""
		r.clearSpeculation()
		saveErr := s.Save(ctx, *r)
		if saveErr == nil {
			_ = m.cleanup(ctx, s, r)
		}
		if local && saveErr == nil && ctx.Err() == nil {
			return m.wake(ctx, s, r)
		}
		return errors.Join(err, saveErr)
	}
	if !local {
		m.retire(r, r.Current)
	}
	r.Current, r.Target, r.Tier, r.Phase = r.Target, Instance{}, Hot, ""
	r.RestoreBackup = false
	r.LastActivity, r.WarmAt, r.NextCheck = m.cfg.Now(), time.Time{}, time.Time{}
	if err := s.Save(ctx, *r); err != nil {
		return err
	}
	_ = m.cleanup(ctx, s, r)
	return nil
}
