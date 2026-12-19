package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// loadLockedTaint is called after pgLockLease. Keep the potentially large
// sets of domains and hashes off the hot heartbeat and token-delta paths.
func loadLockedTaint(ctx context.Context, tx *sql.Tx, r *contracts.Run) error {
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT taint_state FROM agent_runs WHERE id=$1", r.ID).Scan(&raw); err != nil {
		return pgError(err)
	}
	return r.DecodeTaint(raw)
}

func (p *Postgres) SaveTaint(ctx context.Context, claim contracts.Run, update ifc.State) error {
	return p.withStepLease(ctx, claim, func(tx *sql.Tx, locked contracts.Run) error {
		if err := loadLockedTaint(ctx, tx, &locked); err != nil {
			return err
		}
		merged, err := locked.TaintState.Merge(update)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE agent_runs SET taint_state=$2 WHERE id=$1", locked.ID, string(raw))
		return pgError(err)
	})
}
