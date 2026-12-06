package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// WakeSpeculatively starts only an idle, stable personal sandbox. The first
// hint fixes the deadline for the entire owner, including concurrent sessions.
func (m *Manager) WakeSpeculatively(ctx context.Context, owner api.Scope, ttl time.Duration) (bool, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return false, err
	}
	if ttl == 0 {
		ttl = wire.DefaultSpeculativeHoldTTL
	}
	if ttl < wire.MinSpeculativeHoldTTL || ttl > wire.MaxSpeculativeHoldTTL {
		return false, api.ErrInvalid
	}
	if defcon.Current() >= defcon.ShedLuxury {
		return false, nil
	}
	err := m.cfg.Repository.WithSandbox(ctx, owner, TryExclusive, func(ctx context.Context, s Session) error {
		r, err := s.Load(ctx)
		if errors.Is(err, ErrNotFound) {
			r = Record{Owner: owner, SandboxID: wire.OwnerKey(owner), Tier: Cold, Security: m.cfg.Security, LastActivity: m.cfg.Now()}
		} else if err != nil {
			return err
		}
		if r.PendingReset != "" || r.Phase != "" || r.RestoreBackup {
			return ErrBusy
		}
		if r.Tier == Hot {
			if !r.SpeculativeUntil.IsZero() && !m.cfg.Now().Before(r.SpeculativeUntil) {
				return ErrBusy
			}
			return nil
		}
		r.SpeculativeUntil = m.cfg.Now().Add(ttl)
		r.SpeculativeCold = r.Tier == Cold
		return m.wake(ctx, s, &r)
	})
	if errors.Is(err, ErrBusy) || errors.Is(err, scheduler.ErrCapacity) {
		return false, nil
	}
	return err == nil, err
}

func (r *Record) clearSpeculation() {
	if !r.SpeculativeUntil.IsZero() {
		r.SpeculativeUntil, r.SpeculativeCold, r.NextCheck = time.Time{}, false, time.Time{}
	}
}

// Reuse the indexed next_check queue. During a multi-commit transition the
// phase itself stays eligible for recovery before the hold expires.
func (r *Record) scheduleHold() {
	if r.Tier == Hot && r.Phase == "" && !r.SpeculativeUntil.IsZero() && r.NextCheck.IsZero() {
		r.NextCheck = r.SpeculativeUntil
	}
}

// expireWake reconciles a controller loss before HOT was published. No user
// operation was admitted to the target, so its source snapshot remains valid.
func (m *Manager) expireWake(ctx context.Context, s Session, r *Record) error {
	switch {
	case r.Target.NodeID == "":
		// The reservation may have committed before its RPC response was lost.
		err := m.cfg.Allocator.Release(ctx, r.Owner, r.SandboxID, r.Target.Reservation)
		if err != nil && !errors.Is(err, scheduler.ErrNotFound) {
			return err
		}
	case r.Target == r.Current:
		// Replay the idempotent resume in case the node was left mid-transition,
		// then pause at a newer fence and refresh the verified snapshot.
		if err := m.cfg.Nodes.Resume(ctx, r.spec(r.Target)); err != nil {
			return err
		}
		r.Phase, r.Target, r.Tier = "", Instance{}, Hot
		return m.pause(ctx, s, r)
	default:
		m.retire(r, r.Target)
	}
	r.Target, r.Phase = Instance{}, ""
	r.clearSpeculation()
	if err := s.Save(ctx, *r); err != nil {
		return err
	}
	return m.cleanup(ctx, s, r)
}
