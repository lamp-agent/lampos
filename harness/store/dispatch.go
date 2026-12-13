package store

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
)

// A waiting child uses a queue reservation. An immediate child reserves a
// worker at admission. Reclaiming an expired lease keeps its existing slot.
type dispatchUsage struct {
	active, reserved, waiting int
}

type dispatchLoad struct {
	tenant, cluster dispatchUsage
}

func (l dispatchLoad) admit(mode harness.DispatchMode, limits dispatchLimits) bool {
	if mode == harness.Queued {
		return l.tenant.waiting < limits.waiting
	}
	return l.tenant.active+l.tenant.reserved < limits.workers &&
		(limits.cluster == 0 || l.cluster.active+l.cluster.reserved < limits.cluster)
}

func (l dispatchLoad) claim(mode harness.DispatchMode, admitted int, limits dispatchLimits) bool {
	// A rollout may lower a budget. Never expand an existing reservation
	// beyond its recorded limit or let it bypass the current ceiling.
	if limits.workers > 0 {
		admitted = min(admitted, limits.workers)
	}
	tenant, cluster := l.tenant.active, l.cluster.active
	if mode == harness.Queued {
		tenant += l.tenant.reserved
		cluster += l.cluster.reserved
	}
	return tenant < admitted && (limits.cluster == 0 || cluster < limits.cluster)
}

// Synthetic runs are visible only to their exact worker. A live worker bound
// to one user must still count every other user in the same tenant's pool.
const pgDispatchScope = `r.dispatch_limit IS NOT NULL AND r.status IN ('QUEUED','RUNNING')
	AND r.traffic_class=$1 AND ($1='LIVE' OR (` + pgWorkerScope + `))`

const pgDispatchCounts = `count(*) FILTER (WHERE r.status='RUNNING') AS active,
	count(*) FILTER (WHERE r.status='QUEUED' AND r.mode='immediate') AS reserved,
	count(*) FILTER (WHERE r.status='QUEUED' AND r.mode='queued') AS waiting`

// The first read in ClaimRun is a scheduling hint. This separate statement
// under the transaction lock sees concurrent admissions at READ COMMITTED.
// Without a cluster ceiling only the selected tenant contributes to the sum.
func pgDispatchLoad(ctx context.Context, tx *sql.Tx, tenant string, limits dispatchLimits) (dispatchLoad, error) {
	lane := workerCompartment(ctx)
	var l dispatchLoad
	err := tx.QueryRowContext(ctx, `SELECT `+pgDispatchCounts+` FROM agent_runs r
		WHERE `+pgDispatchScope+` AND r.tenant_subject=convert_to($4,'UTF8')`,
		lane.Class, lane.TenantID, lane.UserID, tenant).Scan(&l.tenant.active, &l.tenant.reserved, &l.tenant.waiting)
	if err != nil || limits.cluster == 0 {
		return l, pgError(err)
	}
	err = tx.QueryRowContext(ctx, `SELECT `+pgDispatchCounts+` FROM agent_runs r WHERE `+pgDispatchScope,
		lane.Class, lane.TenantID, lane.UserID).Scan(&l.cluster.active, &l.cluster.reserved, &l.cluster.waiting)
	return l, pgError(err)
}

// Lock order is fleet, then tenant. Default live traffic holds the legacy
// fleet key in shared mode so independent tenants can proceed concurrently
// while old binaries and explicitly capped deployments retain exclusivity.
// A drill always retains its own owner-only key.
func pgLockDispatch(ctx context.Context, tx *sql.Tx, tenant string, limits dispatchLimits, try bool) (bool, error) {
	lane := workerCompartment(ctx)
	lock := func(args string, shared bool, values ...any) (bool, error) {
		name := "pg_advisory_xact_lock"
		if try {
			name = "pg_try_advisory_xact_lock"
		}
		if shared {
			name += "_shared"
		}
		query := "SELECT " + name + "(" + args + ")"
		if try {
			var ok bool
			err := tx.QueryRowContext(ctx, query, values...).Scan(&ok)
			return ok, pgError(err)
		}
		_, err := tx.ExecContext(ctx, query, values...)
		return err == nil, pgError(err)
	}
	shared := lane.Class == traffic.Live && limits.cluster == 0
	ok, err := lock(pgDispatchLockArgs, shared, lane.DrillID, lane.TenantID+"."+lane.UserID)
	if !shared || err != nil || !ok {
		return ok, err
	}
	return lock(`1279348052, hashtext('agent_runs'::regclass::oid::text || ':' || $1::text)`, false, tenant)
}
