package store

import (
	"context"

	"github.com/lamp-agent/lampos/api"
)

// All of an owner's sessions share the same desktop, default browser and parent
// workspace. A pending cloud restore on one must fence manual access through
// its siblings. Conversation-only and edge operations fence only their sessions.
func (m *Memory) CheckComputerControl(ctx context.Context, o api.Scope, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.Validate() != nil || !validID(id) {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return ErrNotFound
	}
	for _, op := range m.timelineOps {
		if op.Terminal() {
			continue
		}
		source := m.sessions[op.SessionID]
		if source != nil && source.session.Owner == o && (op.SessionID == id || op.ChildSessionID == id || op.Checkpoint != nil && op.Checkpoint.TargetKind == "CLOUD_COMPUTER") {
			return api.ErrConflict
		}
	}
	return nil
}

func (p *Postgres) CheckComputerControl(ctx context.Context, o api.Scope, id string) error {
	if o.Validate() != nil || !validID(id) {
		return api.ErrInvalid
	}
	user := "SELECT u.id FROM users u WHERE u.tenant_id=? AND u.subject=?"
	target := "op.result_json->>'target_kind'"
	args := []any{id, tenantDigest(o.TenantID), o.UserID}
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
