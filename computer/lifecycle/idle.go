package lifecycle

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"golang.org/x/sync/errgroup"
)

func (m *Manager) retire(r *Record, i Instance) {
	if i.NodeID != "" && !slices.Contains(r.Retired, i) {
		r.Retired = append(r.Retired, i)
	}
}

func (m *Manager) cleanup(ctx context.Context, s Session, r *Record) error {
	if len(r.Retired) == 0 && len(r.Releases) == 0 {
		return nil
	}
	var remaining []Instance
	var releases []string
	var failure error
	for _, i := range r.Retired {
		if i.NodeID == r.Current.NodeID && i.Generation == r.Current.Generation {
			return api.ErrConflict
		}
		if err := m.cfg.Nodes.Destroy(ctx, r.spec(i)); err != nil {
			remaining = append(remaining, i)
			failure = errors.Join(failure, err)
			continue
		}
		if i.Reservation != "" && !slices.Contains(r.Releases, i.Reservation) {
			r.Releases = append(r.Releases, i.Reservation)
		}
	}
	for _, op := range r.Releases {
		if err := m.cfg.Allocator.Release(ctx, r.Owner, r.SandboxID, op); err != nil && !(r.PendingReset != "" && errors.Is(err, scheduler.ErrNotFound)) {
			releases = append(releases, op)
			failure = errors.Join(failure, err)
		}
	}
	r.Retired, r.Releases = remaining, releases
	if failure != nil {
		r.NextCheck = m.cfg.Now().Add(30 * time.Second)
	} else {
		r.NextCheck = time.Time{}
	}
	return errors.Join(failure, s.Save(ctx, *r))
}

func (m *Manager) pause(ctx context.Context, s Session, r *Record) error {
	if r.Phase != pausing {
		r.Phase = pausing
		r.Fence++
		if err := s.Save(ctx, *r); err != nil {
			return err
		}
	}
	spec := r.spec(r.Current)
	if err := m.cfg.Nodes.Pause(ctx, spec); err != nil {
		return err
	}
	backup, err := m.cfg.Nodes.Backup(ctx, spec)
	if err != nil {
		return err
	}
	if err = backup.Validate(r.Owner, spec.ArchiveID()); err != nil {
		return err
	}
	// A paused container still owns RAM; a paused VM owns local snapshot
	// storage. Keep the same allocation until this generation is destroyed.
	r.Snapshot, r.Tier, r.Phase, r.WarmAt, r.NextCheck = &backup, Warm, "", m.cfg.Now(), time.Time{}
	restoreCold := r.SpeculativeCold
	r.clearSpeculation()
	if restoreCold {
		// Persist the verified backup and eviction intent in one commit.
		return m.evict(ctx, s, r, true)
	}
	if err = s.Save(ctx, *r); err != nil {
		return err
	}
	// The durable transition is finished. Deferred cleanup of an older,
	// unreachable node must not prevent this warm guest from waking.
	_ = m.cleanup(ctx, s, r)
	return nil
}

func (m *Manager) evict(ctx context.Context, s Session, r *Record, justBackedUp bool) error {
	if r.Phase == evicting {
		return m.finishEviction(ctx, s, r)
	}
	if r.Tier == Cold && r.Phase == "" {
		return m.cleanup(ctx, s, r)
	}
	if r.Tier != Warm || r.Phase != "" {
		return ErrBusy
	}
	if r.Snapshot == nil {
		return errors.New("warm sandbox lacks a durable snapshot")
	}
	if !justBackedUp {
		// A cold object may have become unavailable since the local pause.
		// Re-establish its content-addressed receipt before deleting this copy.
		if r.RestoreBackup {
			if err := m.cfg.Nodes.Pause(ctx, r.spec(r.Current)); err != nil {
				return err
			}
		}
		latest, err := m.cfg.Nodes.Backup(ctx, r.spec(r.Current))
		if err != nil {
			return err
		}
		if err = latest.Validate(r.Owner, r.spec(r.Current).ArchiveID()); err != nil {
			return err
		}
		r.Snapshot = &latest
	}
	if r.Fence >= 1<<63-1 {
		return api.ErrConflict
	}
	r.Fence++
	m.retire(r, r.Current)
	r.Current, r.Phase, r.NextCheck = Instance{}, evicting, time.Time{}
	r.RestoreBackup = false
	if err := s.Save(ctx, *r); err != nil {
		return err
	}
	return m.finishEviction(ctx, s, r)
}

func (m *Manager) finishEviction(ctx context.Context, s Session, r *Record) error {
	if err := m.cleanup(ctx, s, r); err != nil {
		return err
	}
	r.Tier, r.Phase, r.NextCheck = Cold, "", time.Time{}
	return s.Save(ctx, *r)
}

func (m *Manager) manual(ctx context.Context, o api.Scope, toCold bool) error {
	if err := traffic.RequireLive(ctx, o.TenantID, o.UserID); err != nil {
		return err
	}
	return m.cfg.Repository.WithSandbox(ctx, o, TryExclusive, func(ctx context.Context, s Session) error {
		r, err := s.Load(ctx)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if r.PendingReset != "" || r.Phase == waking {
			return ErrBusy
		}
		if r.Phase == evicting {
			return m.finishEviction(ctx, s, &r)
		}
		r.clearSpeculation()
		justBackedUp := r.Tier == Hot
		if r.Tier == Hot {
			if r.Phase != pausing {
				a, err := m.cfg.Nodes.Activity(ctx, r.spec(r.Current))
				if err != nil {
					return err
				}
				if a.Active {
					return ErrBusy
				}
			}
			if err = m.pause(ctx, s, &r); err != nil {
				return err
			}
		}
		if toCold {
			return m.evict(ctx, s, &r, justBackedUp)
		}
		return nil
	})
}

// Pause hibernates a quiescent guest. An active command or stream returns ErrBusy.
func (m *Manager) Pause(ctx context.Context, o api.Scope) error { return m.manual(ctx, o, false) }

// Evict archives the current workspace before destroying the local generation.
func (m *Manager) Evict(ctx context.Context, o api.Scope) error { return m.manual(ctx, o, true) }

func (m *Manager) Reap(ctx context.Context) error {
	now := m.cfg.Now()
	owners, err := m.cfg.Repository.Candidates(ctx, now, now.Add(-m.cfg.WarmIdleTimeout), now.Add(-m.cfg.ColdIdleTimeout), m.cfg.BatchSize)
	if err != nil {
		return err
	}
	_, err = m.sweep(ctx, owners, func(ctx context.Context, s Session, r *Record) (bool, error) { return false, m.reapOne(ctx, s, r) })
	return err
}

// EvictNode evicts at most batch warm caches on the pressure-reporting node.
// Rechecking under the owner lock prevents evicting an already moved/woken guest.
func (m *Manager) EvictNode(ctx context.Context, node string, batch int) (int, error) {
	owners, err := m.cfg.Repository.WarmOnNode(ctx, node, m.cfg.Now(), batch)
	if err != nil {
		return 0, err
	}
	return m.sweep(ctx, owners, func(ctx context.Context, s Session, r *Record) (bool, error) {
		if r.Tier != Warm || r.Phase != "" || r.Current.NodeID != node {
			return false, nil
		}
		err := m.evict(ctx, s, r, false)
		return err == nil, err
	})
}

func (m *Manager) sweep(ctx context.Context, owners []api.Scope, work func(context.Context, Session, *Record) (bool, error)) (int, error) {
	var workers errgroup.Group
	workers.SetLimit(8)
	completed := make([]bool, len(owners))
	failures := make([]error, len(owners))
	for i, owner := range owners {
		if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
			failures[i] = err
			continue
		}
		if err := ctx.Err(); err != nil {
			failures[i] = err
			break
		}
		workers.Go(func() error {
			err := m.cfg.Repository.WithSandbox(ctx, owner, TryExclusive, func(ctx context.Context, s Session) error {
				r, err := s.Load(ctx)
				if err != nil {
					return err
				}
				completed[i], err = work(ctx, s, &r)
				if err != nil {
					// Reload the last committed stage. A failed earlier save may
					// have left this goroutine's candidate ahead of durable state.
					latest, loadErr := s.Load(ctx)
					if loadErr == nil {
						latest.NextCheck = m.cfg.Now().Add(30 * time.Second)
						loadErr = s.Save(ctx, latest)
					}
					return errors.Join(err, loadErr)
				}
				return nil
			})
			if err != nil && !errors.Is(err, ErrBusy) {
				failures[i] = err
			}
			return nil
		})
	}
	_ = workers.Wait()
	count := 0
	for _, ok := range completed {
		if ok {
			count++
		}
	}
	return count, errors.Join(failures...)
}

func (m *Manager) reapOne(ctx context.Context, s Session, r *Record) error {
	if r.PendingReset != "" {
		return m.finishReset(ctx, s, r)
	}
	if r.Phase == evicting {
		return m.finishEviction(ctx, s, r)
	}
	if r.Phase == pausing {
		return m.pause(ctx, s, r)
	}
	if r.Phase == waking {
		if !r.SpeculativeUntil.IsZero() {
			// The original owner might have abandoned the draft. A cleanup
			// sweep must never retry an uncommitted speculative allocation.
			if m.cfg.Now().Before(r.SpeculativeUntil) {
				r.NextCheck = r.SpeculativeUntil
				return s.Save(ctx, *r)
			}
			return m.expireWake(ctx, s, r)
		}
		return m.wake(ctx, s, r)
	}
	now := m.cfg.Now()
	if r.Tier == Hot && !r.SpeculativeUntil.IsZero() {
		if now.Before(r.SpeculativeUntil) {
			return m.cleanup(ctx, s, r)
		}
		activity, err := m.cfg.Nodes.Activity(ctx, r.spec(r.Current))
		if err != nil {
			return err
		}
		if activity.Active {
			return s.Touch(ctx, now)
		}
		return m.pause(ctx, s, r)
	}
	if r.Tier == Hot && !r.LastActivity.After(now.Add(-m.cfg.WarmIdleTimeout)) {
		a, err := m.cfg.Nodes.Activity(ctx, r.spec(r.Current))
		if err != nil {
			return err
		}
		if a.Active || a.LastActivity.After(now) {
			return s.Touch(ctx, now)
		}
		if a.LastActivity.After(r.LastActivity) {
			if err := s.Touch(ctx, a.LastActivity); err != nil {
				return err
			}
			r.LastActivity = a.LastActivity
			if r.LastActivity.After(now.Add(-m.cfg.WarmIdleTimeout)) {
				return nil
			}
		}
		return m.pause(ctx, s, r)
	}
	if r.Tier == Warm && !r.WarmAt.After(now.Add(-m.cfg.ColdIdleTimeout)) {
		return m.evict(ctx, s, r, false)
	}
	return m.cleanup(ctx, s, r)
}
