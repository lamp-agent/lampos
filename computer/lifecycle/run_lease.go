package lifecycle

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/drivers"
)

func (m *Manager) SandboxLease(ctx context.Context, owner api.Scope, action string, q wire.SandboxLeaseRequest) error {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	if err := q.Validate(action); err != nil {
		return err
	}
	if err := owner.Validate(); err != nil {
		return err
	}
	if action == wire.LeaseAcquire {
		// Keep the transient visit until the durable reference has committed.
		return m.WithActive(ctx, owner, func(ctx context.Context, _ drivers.Spec) error {
			return m.cfg.Repository.RunLease(ctx, owner, action, q, m.cfg.Now())
		})
	}
	return m.cfg.Repository.RunLease(ctx, owner, action, q, m.cfg.Now())
}

func (m *Manager) AcquireSandboxLease(ctx context.Context, owner api.Scope, session, run string, epoch uint64) error {
	return m.SandboxLease(ctx, owner, wire.LeaseAcquire, wire.SandboxLeaseRequest{SessionID: session, RunID: run, Epoch: epoch})
}

func (m *Manager) RenewSandboxLease(ctx context.Context, owner api.Scope, session, run string, epoch uint64) error {
	return m.SandboxLease(ctx, owner, wire.LeaseRenew, wire.SandboxLeaseRequest{SessionID: session, RunID: run, Epoch: epoch})
}

func (m *Manager) ReleaseSandboxLease(ctx context.Context, owner api.Scope, session, run string, epoch uint64) error {
	return m.SandboxLease(ctx, owner, wire.LeaseRelease, wire.SandboxLeaseRequest{SessionID: session, RunID: run, Epoch: epoch})
}
