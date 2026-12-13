package store

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

// An unbound service is the live worker. Only a worker launched with the
// authenticated compartment can consume jobs for its exact synthetic owner.
func workerCompartment(ctx context.Context) traffic.Compartment {
	if c, ok := traffic.FromContext(ctx); ok {
		return c
	}
	return traffic.Compartment{Class: traffic.Live}
}

func mayWorkFor(ctx context.Context, owner api.Scope) bool {
	current := workerCompartment(ctx)
	if current.TenantID != "" {
		return current.TenantID == owner.TenantID && current.UserID == owner.UserID
	}
	actual, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && actual.Class == traffic.Live
}

// All uses bind $1..$3 from workerCompartment. An index on the authenticated
// tenant/subject resolves a bound owner's internal user ID before claiming.
const pgWorkerScope = `r.traffic_class=$1 AND ($2::text='' OR (r.tenant_subject=convert_to($2,'UTF8')
 AND r.user_id=(SELECT u.id FROM users u WHERE u.tenant_id=sha256(convert_to($2,'UTF8')) AND u.subject=$3)))`

// Live owners contribute to the optional cluster cap even when called with a
// user-bound context. Shadow admission counts only the dedicated owner.
func sameDispatchPool(ctx context.Context, owner api.Scope) bool {
	if workerCompartment(ctx).Class == traffic.DrillShadow {
		return mayWorkFor(ctx, owner)
	}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && c.Class == traffic.Live
}

const pgDispatchLockArgs = `CASE WHEN $1::text='' THEN 1279348050 ELSE 1279348051 END,
	CASE WHEN $1='' THEN 'agent_runs'::regclass::oid::integer ELSE hashtext(current_schema() || ':' || $1 || ':' || $2) END`
