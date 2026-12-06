package store

import (
	"context"
	"database/sql"
	"errors"
	"math"

	"github.com/lamp-agent/lampos/api"
)

// CheckRunCancellation observes the owner decision for previously admitted work.
// An ordinary lease handoff or a completed tool dispatch is not a cancellation.
func (p *Postgres) CheckRunCancellation(ctx context.Context, owner api.Scope, runID, sessionID, agentID string, epoch uint64) error {
	if owner.Validate() != nil || !validID(runID) || !validID(sessionID) || !api.ValidAgentID(agentID) || epoch == 0 || epoch > math.MaxInt64 {
		return api.ErrForbidden
	}
	var status RunStatus
	err := p.db.QueryRowContext(ctx, `SELECT r.status FROM agent_runs r
		JOIN users u ON u.id=r.user_id JOIN sessions s ON s.id=r.session_id
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4
		AND s.agent_id=$5 AND r.lease_epoch >= $6`, runID, tenantDigest(owner.TenantID), owner.UserID, sessionID, agentID, int64(epoch)).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err == nil && status == RunCanceled {
		return api.ErrRunCanceled
	}
	return err
}

func (m *Memory) CheckRunCancellation(ctx context.Context, owner api.Scope, runID, sessionID, agentID string, epoch uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, ok := m.runs[runID]
	h := m.sessions[sessionID]
	if !ok || h == nil || owner != r.Owner || sessionID != r.SessionID || agentID != h.session.AgentID || epoch == 0 || epoch > r.LeaseEpoch {
		return api.ErrForbidden
	}
	if r.Status == RunCanceled {
		return api.ErrRunCanceled
	}
	return nil
}
