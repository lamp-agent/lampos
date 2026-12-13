package scheduler

import (
	"context"
	"database/sql"
	"errors"
)

// A disabled application cannot send another event or cancel its own
// subscriptions. Empty streams have no next_fire_at and would never reach
// fire. Creator erasure also revokes grants before the FK is detached.
// Only permanent revocations qualify for the sweep. Runtime and fire still
// check current authority independently on every operation.
func (Pulse) retireManagedStream(ctx context.Context, tx *sql.Tx) (pulseResult, error) {
	var id string
	err := tx.QueryRowContext(ctx, `SELECT t.id
		FROM tenant_apps app LEFT JOIN users creator ON creator.id=app.developer_user_id
		JOIN triggers t ON t.tenant_id='app.'||app.id
		WHERE app.developer_managed AND app.traffic_class='LIVE'
		  AND (app.status='DISABLED' OR creator.erasing OR app.developer_user_id IS NULL)
		  AND t.status='ACTIVE' AND t.kind='EVENT_STREAM'
		LIMIT 1 FOR UPDATE OF t SKIP LOCKED`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return noWork, nil
	}
	if err != nil {
		return noWork, err
	}
	// Use the same lock and transition as a user cancellation. One
	// transaction touches at most one subscription and its bounded buffer.
	return observed, cancelTrigger(ctx, tx, id)
}
