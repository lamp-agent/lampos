package store

import (
	"context"
	"database/sql"
	"github.com/lamp-agent/lampos/api"
)

// Return a bounded page of active run IDs. A long-lived run may have hundreds
// of completed successors and must not disappear behind recent-history limits.
func (m *Memory) ActiveTimelineRuns(ctx context.Context, o api.Scope, sid string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := m.find(o, sid); err != nil {
		return nil, err
	}
	ids := []string{}
	for id, r := range m.runs {
		if r.SessionID == sid && r.Owner == o && !terminalRun(r.Status) {
			ids = append(ids, id)
			if len(ids) >= MaxPageSize {
				break
			}
		}
	}
	return ids, nil
}
func (p *Postgres) ActiveTimelineRuns(ctx context.Context, o api.Scope, sid string) ([]string, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = pgAuthorizeHistory(ctx, tx, o, sid); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT id FROM agent_runs WHERE session_id=$1 AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL') ORDER BY id LIMIT $2", sid, MaxPageSize)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
