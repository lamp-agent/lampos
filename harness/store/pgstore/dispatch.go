package pgstore

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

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
func pgDispatchLoad(ctx context.Context, tx *sql.Tx, tenant string, limits contracts.DispatchLimits) (contracts.DispatchLoad, error) {
	lane := contracts.WorkerCompartment(ctx)
	var l contracts.DispatchLoad
	err := tx.QueryRowContext(ctx, `SELECT `+pgDispatchCounts+` FROM agent_runs r
		WHERE `+pgDispatchScope+` AND r.tenant_subject=convert_to($4,'UTF8')`,
		lane.Class, lane.TenantID, lane.UserID, tenant).Scan(&l.Tenant.Active, &l.Tenant.Reserved, &l.Tenant.Waiting)
	if err != nil || limits.Cluster == 0 {
		return l, pgError(err)
	}
	err = tx.QueryRowContext(ctx, `SELECT `+pgDispatchCounts+` FROM agent_runs r WHERE `+pgDispatchScope,
		lane.Class, lane.TenantID, lane.UserID).Scan(&l.Cluster.Active, &l.Cluster.Reserved, &l.Cluster.Waiting)
	return l, pgError(err)
}

// Lock order is fleet, then tenant. Default live traffic holds the legacy
// fleet key in shared mode so independent tenants can proceed concurrently
// while old binaries and explicitly capped deployments retain exclusivity.
// A drill always retains its own owner-only key.
func pgLockDispatch(ctx context.Context, tx *sql.Tx, tenant string, limits contracts.DispatchLimits, try bool) (bool, error) {
	lane := contracts.WorkerCompartment(ctx)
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
	shared := lane.Class == traffic.Live && limits.Cluster == 0
	ok, err := lock(pgDispatchLockArgs, shared, lane.DrillID, lane.TenantID+"."+lane.UserID)
	if !shared || err != nil || !ok {
		return ok, err
	}
	return lock(`1279348052, hashtext('agent_runs'::regclass::oid::text || ':' || $1::text)`, false, tenant)
}

// All uses bind $1..$3 from workerCompartment. An index on the authenticated
// tenant/subject resolves a bound owner's internal user ID before claiming.
const pgWorkerScope = `r.traffic_class=$1 AND ($2::text='' OR (r.tenant_subject=convert_to($2,'UTF8')
 AND r.user_id=(SELECT u.id FROM users u WHERE u.tenant_id=sha256(convert_to($2,'UTF8')) AND u.subject=$3)))`

const pgDispatchLockArgs = `CASE WHEN $1::text='' THEN 1279348050 ELSE 1279348051 END,
	CASE WHEN $1='' THEN 'agent_runs'::regclass::oid::integer ELSE hashtext(current_schema() || ':' || $1 || ':' || $2) END`
