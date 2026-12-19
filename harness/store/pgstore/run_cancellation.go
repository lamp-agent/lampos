package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"math"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// CheckRunCancellation observes the owner decision for previously admitted work.
// An ordinary lease handoff or a completed tool dispatch is not a cancellation.
func (p *Postgres) CheckRunCancellation(ctx context.Context, owner api.Scope, runID, sessionID, agentID string, epoch uint64) error {
	if owner.Validate() != nil || !contracts.ValidID(runID) || !contracts.ValidID(sessionID) || !api.ValidAgentID(agentID) || epoch == 0 || epoch > math.MaxInt64 {
		return api.ErrForbidden
	}
	var status contracts.RunStatus
	err := p.db.QueryRowContext(ctx, `SELECT r.status FROM agent_runs r
		JOIN users u ON u.id=r.user_id JOIN sessions s ON s.id=r.session_id
		WHERE r.id=$1 AND u.tenant_id=$2 AND u.subject=$3 AND r.session_id=$4
		AND s.agent_id=$5 AND r.lease_epoch >= $6`, runID, contracts.TenantDigest(owner.TenantID), owner.UserID, sessionID, agentID, int64(epoch)).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrForbidden
	}
	if err == nil && status == contracts.RunCanceled {
		return api.ErrRunCanceled
	}
	return err
}
