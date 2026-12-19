package memstore

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// All of an owner's sessions share the same desktop, default browser and parent
// workspace. A pending cloud restore on one must fence manual access through
// its siblings. Conversation-only and edge operations fence only their sessions.
func (m *Memory) CheckComputerControl(ctx context.Context, o api.Scope, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return contracts.ErrNotFound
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
