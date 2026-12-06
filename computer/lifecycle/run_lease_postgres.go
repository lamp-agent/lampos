package lifecycle

import (
	"context"
	"database/sql"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func (p *Postgres) RunLease(ctx context.Context, owner api.Scope, action string, q wire.SandboxLeaseRequest, at time.Time) error {
	box, id := wire.OwnerKey(owner), q.VisitID()
	return p.withVisitLock(ctx, wire.SandboxLockKey(owner), func(tx *sql.Tx) error {
		var result sql.Result
		var err error
		switch action {
		case wire.LeaseAcquire:
			result, err = tx.ExecContext(ctx, `INSERT INTO computer_sandbox_visits(sandbox_id,visit_id,expires_at)
SELECT sandbox_id,$4,clock_timestamp()+$5 * interval '1 second' FROM computer_cluster_sandboxes
WHERE sandbox_id=$1 AND owner_tenant=$2 AND owner_user=$3 AND tier='HOT' AND phase=''
ON CONFLICT(sandbox_id,visit_id) DO UPDATE SET expires_at=EXCLUDED.expires_at`,
				box, owner.TenantID, owner.UserID, id, int(wire.SandboxLeaseTTL/time.Second))
		case wire.LeaseRenew:
			result, err = tx.ExecContext(ctx, `UPDATE computer_sandbox_visits SET expires_at=clock_timestamp()+$3 * interval '1 second'
WHERE sandbox_id=$1 AND visit_id=$2 AND expires_at>clock_timestamp()`, box, id, int(wire.SandboxLeaseTTL/time.Second))
		case wire.LeaseRelease:
			result, err = tx.ExecContext(ctx, `DELETE FROM computer_sandbox_visits WHERE sandbox_id=$1 AND visit_id=$2`, box, id)
		default:
			return api.ErrInvalid
		}
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if action == wire.LeaseRelease && count == 0 {
			return nil
		}
		if count != 1 {
			return api.ErrConflict
		}
		return (pgSession{tx, owner, Shared}).Touch(ctx, at)
	})
}
