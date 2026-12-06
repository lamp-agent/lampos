package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func (h *handsAdapter) WorkspaceSnapshot(ctx context.Context, owner api.Scope, q hands.SnapshotRequest) (hands.SnapshotResult, error) {
	var out hands.SnapshotResult
	if h == nil {
		return out, errWorkbenchUnavailable
	}
	if identity.HasBoundPassport(ctx) {
		if err := pinPersonalComputer(ctx, owner); err != nil {
			return out, err
		}
	}
	client, err := h.forOwner(owner)
	if err != nil {
		return out, err
	}
	return client.WorkspaceSnapshot(ctx, owner, q)
}

func (s *service) manualWorkspaceSnapshot(ctx context.Context, owner api.Scope, q hands.SnapshotRequest) (hands.SnapshotResult, error) {
	var out hands.SnapshotResult
	if s.hands == nil || !hands.ValidSessionID(q.SessionID) {
		return out, api.ErrForbidden
	}
	probe := hands.ManualSnapshotScope(q)
	ctx, err := s.userComputerContext(ctx, owner, q.SessionID, probe)
	if err != nil {
		return out, err
	}
	session, err := executionSession(ctx, owner, q.SessionID)
	if err != nil {
		return out, err
	}
	if q.AgentID != "" && q.AgentID != session.AgentID || q.AgentVersion != 0 && q.AgentVersion != session.AgentVersion {
		return out, api.ErrConflict
	}
	q.AgentID, q.AgentVersion = session.AgentID, session.AgentVersion
	if err := q.Validate(); err != nil {
		return out, err
	}
	if q.SourceSessionID != "" && q.Action != "abandon" {
		srcCtx, err := s.userComputerContext(ctx, owner, q.SourceSessionID, probe)
		if err != nil {
			return out, err
		}
		src, err := executionSession(srcCtx, owner, q.SourceSessionID)
		if err != nil || src.AgentID != session.AgentID {
			return out, api.ErrForbidden
		}
	}
	ctx = context.WithValue(ctx, manualControlKey{}, manualControl{owner: owner, session: q.SessionID, scope: hands.ManualSnapshotScope(q)})
	return s.hands.WorkspaceSnapshot(ctx, owner, q)
}
