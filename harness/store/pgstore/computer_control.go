package pgstore

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) CheckComputerControl(ctx context.Context, o api.Scope, id string) error {
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.ErrInvalid
	}
	user := "SELECT u.id FROM users u WHERE u.tenant_id=? AND u.subject=?"
	target := "op.result_json->>'target_kind'"
	args := []any{id, contracts.TenantDigest(o.TenantID), o.UserID}
	// This also authorizes an archived session selected for explicit workspace
	// cleanup. An unowned session produces no row, even when its ID is known.
	stmt := "SELECT EXISTS(SELECT 1 FROM session_timeline_operations op WHERE op.user_id=dot.user_id AND op.state='PENDING' AND (op.session_id=s.id OR op.target_child_session_id=s.id OR " + target + "='CLOUD_COMPUTER')) FROM sessions s JOIN dots dot ON dot.id=s.dot_id WHERE s.id=@ AND dot.user_id=(" + user + ")"
	var blocked bool
	if err := p.db.QueryRowContext(ctx, bindTimelineQuery(stmt), args...).Scan(&blocked); err != nil {
		return pgError(err)
	}
	if blocked {
		return api.ErrConflict
	}
	return nil
}
