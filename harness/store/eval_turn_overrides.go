package store

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"

	"github.com/lamp-agent/lampos/api"
)

// RunOverridesAt returns the settings recorded for the run that committed
// this user event. Legacy and realtime turns may have no associated run.
func (m *Memory) RunOverridesAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (json.RawMessage, error) {
	return m.evalTurnField(ctx,owner,sessionID,originSeq,false)
}
func (m *Memory) EvalPromptAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (string,error) {
	v,err:=m.evalTurnField(ctx,owner,sessionID,originSeq,true)
	return string(v),err
}
func (m *Memory) evalTurnField(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64, prompt bool) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if originSeq == 0 {
		return nil, api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	session := m.sessions[sessionID]
	if session == nil || session.session.Owner != owner {
		return nil, ErrNotFound
	}
	for i := len(m.runOrder) - 1; i >= 0; i-- {
		run := m.runs[m.runOrder[i]]
		if run.Owner != owner || run.SessionID != sessionID || run.Status != RunCompleted {
			continue
		}
		var origin struct{ OriginSeq uint64; Prompt string `json:"eval_system_prompt"` }
		if json.Unmarshal(run.Checkpoint, &origin) == nil && origin.OriginSeq == originSeq {
			if prompt{return []byte(origin.Prompt),nil}
			return bytes.Clone(run.Overrides), nil
		}
	}
	return nil, nil
}

func (p *Postgres) RunOverridesAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (json.RawMessage, error) {
	return p.evalTurnField(ctx,owner,sessionID,originSeq,"r.run_overrides")
}
func (p *Postgres) EvalPromptAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (string,error) {
	v,err:=p.evalTurnField(ctx,owner,sessionID,originSeq,"r.checkpoint->>'eval_system_prompt'")
	return string(v),err
}
func (p *Postgres) evalTurnField(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64, field string) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if !validID(sessionID) {
		return nil, ErrNotFound
	}
	if originSeq == 0 {
		return nil, api.ErrInvalid
	}
	var raw []byte
	// Use the indexed session and its authorized Dot before inspecting
	// checkpoints. An owned legacy session returns SQL NULL for its overrides.
	err := p.db.QueryRowContext(ctx, `SELECT (SELECT `+field+` FROM agent_runs r
		WHERE r.session_id=s.id AND r.dot_id=s.dot_id AND r.status='COMPLETED'
		AND r.checkpoint->>'OriginSeq'=$4 ORDER BY r.enqueue_no DESC LIMIT 1)
		FROM sessions s WHERE s.id=$3 AND s.dot_id=(`+pgOwnedDot+`)`, tenantDigest(owner.TenantID), owner.UserID, sessionID, strconv.FormatUint(originSeq, 10)).Scan(&raw)
	return json.RawMessage(raw), pgError(err)
}
