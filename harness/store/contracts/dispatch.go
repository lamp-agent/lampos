package contracts

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
)

// A waiting child uses a queue reservation. An immediate child reserves a
// worker at admission. Reclaiming an expired lease keeps its existing slot.
type DispatchUsage struct {
	Active, Reserved, Waiting int
}

type DispatchLoad struct {
	Tenant, Cluster DispatchUsage
}

func (l DispatchLoad) Admit(mode harness.DispatchMode, limits DispatchLimits) bool {
	if mode == harness.Queued {
		return l.Tenant.Waiting < limits.Waiting
	}
	return l.Tenant.Active+l.Tenant.Reserved < limits.Workers &&
		(limits.Cluster == 0 || l.Cluster.Active+l.Cluster.Reserved < limits.Cluster)
}

func (l DispatchLoad) Claim(mode harness.DispatchMode, admitted int, limits DispatchLimits) bool {
	// A rollout may lower a budget. Never expand an existing reservation
	// beyond its recorded limit or let it bypass the current ceiling.
	if limits.Workers > 0 {
		admitted = min(admitted, limits.Workers)
	}
	tenant, cluster := l.Tenant.Active, l.Cluster.Active
	if mode == harness.Queued {
		tenant += l.Tenant.Reserved
		cluster += l.Cluster.Reserved
	}
	return tenant < admitted && (limits.Cluster == 0 || cluster < limits.Cluster)
}

// An unbound service is the live worker. Only a worker launched with the
// authenticated compartment can consume jobs for its exact synthetic owner.
func WorkerCompartment(ctx context.Context) traffic.Compartment {
	if c, ok := traffic.FromContext(ctx); ok {
		return c
	}
	return traffic.Compartment{Class: traffic.Live}
}

func MayWorkFor(ctx context.Context, owner api.Scope) bool {
	current := WorkerCompartment(ctx)
	if current.TenantID != "" {
		return current.TenantID == owner.TenantID && current.UserID == owner.UserID
	}
	actual, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && actual.Class == traffic.Live
}
