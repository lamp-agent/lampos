package hands

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/internal/pressure"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type speculativeBackend interface {
	WakeSpeculatively(context.Context, api.Scope, time.Duration) (bool, error)
}

func (d *desktop) idleAction() string {
	if d.cleanupPending || d.speculativeCold {
		return "stop"
	}
	return "pause"
}

// The caller owns d.gate. A committed request can reclaim an unused hold
// before its deadline. Never wait on a second owner's gate or stop a visitor.
func (s *Service) reserveDesktop(ctx context.Context, d *desktop) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.active {
		return nil
	}
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	if !d.speculativeUntil.IsZero() && s.activeDesktops*5 > s.cfg.MaxDesktops*4 {
		return ErrCapacity
	}
	if s.activeDesktops >= s.cfg.MaxDesktops {
		var victim *desktop
		for _, other := range s.desks {
			if other.speculativeUntil.IsZero() || !other.active || other.users != 0 || other.cleanupPending || s.localLeaseCountLocked(other, time.Now()) != 0 {
				continue
			}
			select {
			case other.gate <- struct{}{}:
				other.users++
				victim = other
			default:
				continue
			}
			break
		}
		if victim == nil {
			return ErrCapacity
		}
		s.mu.Unlock()
		err := s.local.Transition(ctx, victim.ref, victim.idleAction())
		s.mu.Lock()
		if err == nil {
			s.deactivateLocked(victim)
		}
		s.dropDesktopUserLocked(victim)
		<-victim.gate
		if err != nil {
			return errors.Join(ErrCapacity, err)
		}
	}
	d.active = true
	s.activeDesktops++
	return nil
}

// WakeSpeculatively never visits the workspace, issues a desktop capability,
// or creates a job. The caller has already authorized the session and Agent.
func (s *Service) WakeSpeculatively(parent context.Context, owner api.Scope, sessionID string, ttl time.Duration) (bool, error) {
	if ttl == 0 {
		ttl = wire.DefaultSpeculativeHoldTTL
	}
	if !wire.ValidSessionID(sessionID) || ttl < wire.MinSpeculativeHoldTTL || ttl > wire.MaxSpeculativeHoldTTL {
		return false, api.ErrInvalid
	}
	if trusted := requestSession(parent); trusted != "" && trusted != sessionID {
		return false, api.ErrForbidden
	}
	if defcon.Current() >= defcon.ShedLuxury {
		return false, nil
	}
	ref, err := s.ref(parent, owner)
	if err != nil {
		return false, err
	}
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return false, err
	}
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.cfg.Cluster != nil {
		backend, ok := s.cfg.Cluster.(speculativeBackend)
		if !ok {
			return false, nil
		}
		return backend.WakeSpeculatively(ctx, owner, ttl)
	}
	high := s.cfg.MemoryPressure
	if high == nil {
		high = pressure.High
	}
	if high() {
		return false, nil
	}

	// No queuing behind an active owner. A repeated hint cannot slide the
	// expiry, convert a normal guest into a speculative one, or delay cleanup.
	s.mu.Lock()
	if d := s.desks[ref.ID]; d != nil {
		ready := d.active && d.users == 0 && !d.cleanupPending && (d.speculativeUntil.IsZero() || time.Now().Before(d.speculativeUntil))
		s.mu.Unlock()
		return ready, nil
	}
	now := time.Now()
	d := &desktop{ref: ref, gate: make(chan struct{}, 1), users: 1, last: now, speculativeUntil: now.Add(ttl)}
	d.gate <- struct{}{}
	s.desks[ref.ID] = d
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.dropDesktopUserLocked(d)
		<-d.gate
		s.mu.Unlock()
	}()

	// Only an explicit visit may resume a pending factory reset.
	reset, found, err := s.maintenanceRecord(ref.OwnerKey, digest("reset-intent", ref.OwnerKey))
	if err != nil || found && reset.Receipt.Status != wire.JobSucceeded {
		return false, err
	}
	if err := s.ensure(ctx, d); err != nil {
		if errors.Is(err, ErrCapacity) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}
