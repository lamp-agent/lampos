package lifecycle

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
)

// ArchiveEraser removes every object of a single lifetime of the owner's disk.
// Retries, including delayed requests, cannot erase any later lifetime.
type ArchiveEraser interface {
	PurgeArchive(context.Context, api.Scope, uint64) error
}

func (m *Manager) Reset(ctx context.Context, owner api.Scope, operationID string) error {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	if !wire.ValidMaintenanceID(operationID) {
		return api.ErrInvalid
	}
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(operationID)))
	return m.cfg.Repository.WithSandbox(ctx, owner, TryExclusive, func(ctx context.Context, s Session) error {
		r, err := s.Load(ctx)
		if errors.Is(err, ErrNotFound) {
			r = Record{Owner: owner, SandboxID: wire.OwnerKey(owner), Security: m.cfg.Security, Tier: Cold, LastActivity: m.cfg.Now()}
		} else if err != nil {
			return err
		}
		if done, err := s.ResetCompleted(ctx, key); err != nil || done {
			return err
		}
		if r.PendingReset != "" && r.PendingReset != key {
			return ErrBusy
		}
		if r.PendingReset == "" {
			if _, ok := m.cfg.Nodes.(ArchiveEraser); !ok {
				return errors.New("snapshot deletion unavailable")
			}
			if r.Fence >= 1<<63-1 || r.ArchiveEpoch >= 1<<63-1 {
				return api.ErrConflict
			}
			r.Fence++
			m.retire(&r, r.Current)
			m.retire(&r, r.Target)
			if r.Target.NodeID == "" && r.Target.Reservation != "" && !slices.Contains(r.Releases, r.Target.Reservation) {
				r.Releases = append(r.Releases, r.Target.Reservation)
			}
			r.Current, r.Target, r.Phase = Instance{}, Instance{}, resetting
			r.clearSpeculation()
			r.RestoreBackup, r.PendingReset = false, key
			r.NextCheck = time.Time{}
			if err := s.Save(ctx, r); err != nil {
				return err
			}
		}
		return m.finishReset(ctx, s, &r)
	})
}

func (m *Manager) finishReset(ctx context.Context, s Session, r *Record) error {
	if err := m.cleanup(ctx, s, r); err != nil {
		return err
	}
	eraser, ok := m.cfg.Nodes.(ArchiveEraser)
	if !ok {
		return errors.New("snapshot deletion unavailable")
	}
	if err := eraser.PurgeArchive(ctx, r.Owner, r.ArchiveEpoch); err != nil {
		return err
	}
	r.ArchiveEpoch++
	key := r.PendingReset
	r.PendingReset, r.Snapshot = "", nil
	r.Tier, r.Phase = Cold, ""
	r.LastActivity, r.WarmAt, r.NextCheck = m.cfg.Now(), time.Time{}, time.Time{}
	return s.CommitReset(ctx, *r, key)
}
