package hands

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type workspaceMaintenance interface {
	PurgeWorkspace(context.Context, api.Scope, string) error
	ResetComputer(context.Context, api.Scope, string) error
}

type localMaintenance interface {
	PurgeSession(context.Context, Resource, string) error
	ResetDesktop(context.Context, Resource) error
}

func (s *Service) hasDesktopLease(ref Resource) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(time.Now())
	for _, l := range s.leases {
		if l.ref == ref {
			return true
		}
	}
	return false
}

func (s *Service) PurgeWorkspace(ctx context.Context, owner api.Scope, sessionID string) error {
	if !wire.ValidSessionID(sessionID) {
		return api.ErrInvalid
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return err
	}
	defer done()
	if s.cfg.Cluster != nil {
		backend, ok := s.cfg.Cluster.(workspaceMaintenance)
		if !ok {
			return ErrUnavailable
		}
		return backend.PurgeWorkspace(ctx, owner, sessionID)
	}
	driver, ok := s.driver.(localMaintenance)
	if !ok {
		return ErrUnavailable
	}
	if err := s.ensure(ctx, d); err != nil {
		return err
	}
	return s.local.call(ctx, "purge_session", func(ctx context.Context) error { return driver.PurgeSession(ctx, d.ref, sessionID) })
}

func (s *Service) ResetComputer(ctx context.Context, owner api.Scope, operationID string) error {
	if !wire.ValidMaintenanceID(operationID) {
		return api.ErrInvalid
	}
	d, done, err := s.lockDesktop(ctx, owner)
	if err != nil {
		return err
	}
	defer done()
	if s.hasDesktopLease(d.ref) || s.driver != nil && s.hasRunReference(d.ref) {
		return api.ErrConflict
	}
	if s.cfg.Cluster != nil {
		backend, ok := s.cfg.Cluster.(workspaceMaintenance)
		if !ok {
			return ErrUnavailable
		}
		return backend.ResetComputer(ctx, owner, operationID)
	}
	if _, ok := s.driver.(localMaintenance); !ok {
		return ErrUnavailable
	}
	key := digest("reset-completed", d.ref.OwnerKey, operationID)
	if _, ok, err := s.maintenanceRecord(d.ref.OwnerKey, key); err != nil || ok {
		return err
	}
	pending := jobRecord{SubjectKey: d.ref.OwnerKey, OwnerKey: d.ref.OwnerKey, SessionID: "computer-reset", RequestHash: key, Receipt: wire.JobReceipt{ID: digest("reset-intent", d.ref.OwnerKey), Status: wire.JobRunning}}
	if err := s.saveMaintenance(pending); err != nil {
		return err
	}
	return s.finishLocalReset(ctx, d, pending)
}

func (s *Service) maintenanceRecord(subject, key string) (jobRecord, bool, error) {
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	return s.jobs.load(subject, key)
}
func (s *Service) saveMaintenance(r jobRecord) error {
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	return s.jobs.save(r)
}

// The local journal has an exclusive process lock. Recovery runs before a
// desktop can start or accept a new command, including after a lost response.
func (s *Service) resumeLocalReset(ctx context.Context, d *desktop) error {
	if s.driver == nil {
		return nil
	}
	r, ok, err := s.maintenanceRecord(d.ref.OwnerKey, digest("reset-intent", d.ref.OwnerKey))
	if err != nil || !ok {
		return err
	}
	if r.OwnerKey != d.ref.OwnerKey || r.SessionID != "computer-reset" {
		return api.ErrForbidden
	}
	if r.Receipt.Status == wire.JobSucceeded {
		return nil
	}
	if r.Receipt.Status != wire.JobRunning {
		return ErrUnavailable
	}
	return s.finishLocalReset(ctx, d, r)
}

func (s *Service) finishLocalReset(ctx context.Context, d *desktop, pending jobRecord) error {
	if !validMaintenanceDigest(pending.RequestHash) {
		return ErrUnavailable
	}
	if _, done, err := s.maintenanceRecord(d.ref.OwnerKey, pending.RequestHash); err != nil {
		return err
	} else if !done {
		driver, ok := s.driver.(localMaintenance)
		if !ok {
			return ErrUnavailable
		}
		if err := s.local.call(ctx, "reset_desktop", func(ctx context.Context) error { return driver.ResetDesktop(ctx, d.ref) }); err != nil {
			return err
		}
		s.deactivate(d)
		complete := pending
		complete.Receipt.ID, complete.Receipt.Status = pending.RequestHash, wire.JobSucceeded
		if err := s.saveMaintenance(complete); err != nil {
			return err
		}
	}
	pending.Receipt.Status = wire.JobSucceeded
	return s.saveMaintenance(pending)
}

func validMaintenanceDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}
