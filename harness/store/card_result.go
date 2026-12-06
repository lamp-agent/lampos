package store

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// ToolCardResult returns a committed tool receipt scoped to its owner, session
// and run. A provider that reuses a call ID cannot select an ambiguous receipt.
func (m *Memory) ToolCardResult(ctx context.Context, o api.Scope, sid, rid, cid string) (json.RawMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[sid]
	r, ok := m.runs[rid]
	if !ok || r.Owner != o || r.SessionID != sid || h == nil || h.session.Owner != o {
		return nil, ErrNotFound
	}
	var found json.RawMessage
	for _, e := range h.stream {
		if e.RunID != rid || e.Type != "tool.result" {
			continue
		}
		var ref struct {
			ID string `json:"call_id"`
		}
		if err := json.Unmarshal(e.Data, &ref); err != nil {
			return nil, err
		}
		if ref.ID == cid {
			if found != nil {
				return nil, api.ErrConflict
			}
			found = e.Data
		}
	}
	if found == nil {
		return nil, ErrNotFound
	}
	return bytes.Clone(found), nil
}
func (p *Postgres) ToolCardResult(ctx context.Context, o api.Scope, sid, rid, cid string) (json.RawMessage, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT e.data FROM run_stream_events e JOIN sessions s ON s.id=e.session_id
		JOIN agent_runs r ON r.id=e.run_id AND r.session_id=s.id
		WHERE s.dot_id=(`+pgOwnedDot+`) AND s.id=$3 AND r.id=$4 AND e.event_type='tool.result' AND e.data->>'call_id'=$5 LIMIT 2`, tenantDigest(o.TenantID), o.UserID, sid, rid, cid)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	var found json.RawMessage
	for rows.Next() {
		if found != nil {
			return nil, api.ErrConflict
		}
		if err := rows.Scan(&found); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if found == nil {
		return nil, ErrNotFound
	}
	return found, nil
}
