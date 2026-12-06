package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

type DrillToolRecorder interface {
	RecordDrillTool(context.Context, traffic.ToolReceipt, *Run) (json.RawMessage, error)
	LookupDrillTool(context.Context, traffic.ToolReceipt, *Run) (json.RawMessage, error)
}
type drillToolKey struct{ run, operation string }
type drillHistory struct {
	calls map[drillToolKey]traffic.ToolReceipt
	bytes int
}

func validateDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) error {
	c, err := traffic.ForRequest(ctx, r.TenantID, r.UserID)
	if err != nil || c != r.Compartment || r.Class != traffic.DrillShadow || !validID(r.SessionID) {
		return api.ErrForbidden
	}
	if claim != nil && (r.RunID != claim.ID || r.SessionID != claim.SessionID || r.TenantID != claim.Owner.TenantID || r.UserID != claim.Owner.UserID) || claim == nil && r.RunID != "" {
		return ErrStaleLeaseFence
	}
	if len(r.OperationID) != 64 || len(r.ToolName) == 0 || len(r.ToolName) > 128 || len(r.Arguments) > 4<<20 || len(r.Result) > 64<<10 || !json.Valid(r.Arguments) {
		return api.ErrInvalid
	}
	return nil
}

func (m *Memory) LookupDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) (json.RawMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.drillToolSessionLocked(ctx, r, claim)
	if err != nil {
		return nil, err
	}
	return h.drill.lookup(r)
}

func (m *Memory) drillToolSessionLocked(ctx context.Context, r traffic.ToolReceipt, claim *Run) (*history, error) {
	if err := validateDrillTool(ctx, r, claim); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[r.SessionID]
	if h == nil || h.session.Owner != (api.Scope{TenantID: r.TenantID, UserID: r.UserID}) {
		return nil, api.ErrForbidden
	}
	if claim != nil {
		if _, err := m.leaseLocked(ctx, *claim); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (d *drillHistory) lookup(r traffic.ToolReceipt) (json.RawMessage, error) {
	if d == nil {
		return nil, nil
	}
	prior, ok := d.calls[drillToolKey{r.RunID, r.OperationID}]
	if !ok {
		return nil, nil
	}
	if prior.ToolName != r.ToolName || !SameToolArguments(prior.Arguments, r.Arguments) {
		return nil, api.ErrConflict
	}
	return slices.Clone(prior.Result), nil
}

func (m *Memory) RecordDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) (json.RawMessage, error) {
	if !json.Valid(r.Result) {
		return nil, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h, err := m.drillToolSessionLocked(ctx, r, claim)
	if err != nil {
		return nil, err
	}
	if prior, err := h.drill.lookup(r); prior != nil || err != nil {
		return prior, err
	}
	if h.drill == nil {
		h.drill = &drillHistory{calls: make(map[drillToolKey]traffic.ToolReceipt)}
	}
	size := len(r.Arguments) + len(r.Result)
	if len(h.drill.calls) >= 1024 || size+h.drill.bytes > 8<<20 {
		return nil, api.ErrQuotaExceeded
	}
	r.RecordedAt = time.Now().UTC()
	r.Arguments = slices.Clone(r.Arguments)
	r.Result = slices.Clone(r.Result)
	h.drill.calls[drillToolKey{r.RunID, r.OperationID}] = r
	h.drill.bytes += size
	return slices.Clone(r.Result), nil
}
func (m *Memory) DrillToolCalls(ctx context.Context, owner api.Scope, sid string) ([]traffic.ToolReceipt, error) {
	c, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil || c.Class != traffic.DrillShadow {
		return nil, api.ErrForbidden
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[sid]
	if h == nil || h.session.Owner != owner {
		return nil, api.ErrForbidden
	}
	var out []traffic.ToolReceipt
	if h.drill != nil {
		for _, r := range h.drill.calls {
			r.Arguments = slices.Clone(r.Arguments)
			r.Result = slices.Clone(r.Result)
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b traffic.ToolReceipt) int { return a.RecordedAt.Compare(b.RecordedAt) })
	return out, nil
}
func (p *Postgres) RecordDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) (json.RawMessage, error) {
	if !json.Valid(r.Result) {
		return nil, api.ErrInvalid
	}
	if err := validateDrillTool(ctx, r, claim); err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var expiry time.Time
	if claim != nil {
		run, err := pgLockLease(ctx, tx, *claim)
		if err != nil {
			return nil, err
		}
		expiry = run.LeaseExpiresAt
	}
	var out []byte
	const put = `INSERT INTO drill_intercepted_calls(drill_id,tenant_id,user_id,session_id,run_id,operation_id,tool_name,args,result)
 SELECT $1,$2,$3,s.id,$5,$6,$7,$8::jsonb,$9::jsonb FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
 WHERE s.id=$4 AND s.traffic_class='DRILL_SHADOW' AND s.drill_id=$1 AND u.tenant_id=$10 AND u.subject=$3 AND NOT u.erasing
 ON CONFLICT(drill_id,tenant_id,user_id,session_id,run_id,operation_id) DO NOTHING RETURNING result`
	err = tx.QueryRowContext(ctx, put, r.DrillID, r.TenantID, r.UserID, r.SessionID, r.RunID, r.OperationID, r.ToolName, string(r.Arguments), string(r.Result), tenantDigest(r.TenantID)).Scan(&out)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `SELECT result FROM drill_intercepted_calls WHERE drill_id=$1 AND tenant_id=$2 AND user_id=$3 AND session_id=$4 AND run_id=$5 AND operation_id=$6 AND tool_name=$7 AND args=$8::jsonb`, r.DrillID, r.TenantID, r.UserID, r.SessionID, r.RunID, r.OperationID, r.ToolName, string(r.Arguments)).Scan(&out)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, api.ErrConflict
		}
	}
	if err != nil {
		return nil, pgError(err)
	}
	if claim != nil {
		if err := pgCheckExpiry(ctx, tx, expiry); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, pgError(err)
	}
	// jsonb may change whitespace; return a stable compact response on every lease.
	var compact bytes.Buffer
	if err = json.Compact(&compact, out); err != nil {
		return nil, err
	}
	return compact.Bytes(), nil
}

func (p *Postgres) LookupDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *Run) (json.RawMessage, error) {
	if err := validateDrillTool(ctx, r, claim); err != nil {
		return nil, err
	}
	if claim != nil {
		if err := p.CheckRunLease(ctx, *claim); err != nil {
			return nil, err
		}
	}
	if _, err := p.Get(ctx, api.Scope{TenantID: r.TenantID, UserID: r.UserID}, r.SessionID); err != nil {
		return nil, err
	}
	var out []byte
	var same bool
	err := p.db.QueryRowContext(ctx, `SELECT result,(tool_name=$7 AND args=$8::jsonb) FROM drill_intercepted_calls WHERE drill_id=$1 AND tenant_id=$2 AND user_id=$3 AND session_id=$4 AND run_id=$5 AND operation_id=$6`, r.DrillID, r.TenantID, r.UserID, r.SessionID, r.RunID, r.OperationID, r.ToolName, string(r.Arguments)).Scan(&out, &same)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, api.ErrConflict
	}
	var compact bytes.Buffer
	if err = json.Compact(&compact, out); err != nil {
		return nil, err
	}
	return compact.Bytes(), nil
}
func (p *Postgres) DrillToolCalls(ctx context.Context, owner api.Scope, sid string) ([]traffic.ToolReceipt, error) {
	c, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil || c.Class != traffic.DrillShadow {
		return nil, api.ErrForbidden
	}
	if _, err = p.Get(ctx, owner, sid); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT run_id,operation_id,tool_name,args,result,recorded_at FROM drill_intercepted_calls WHERE drill_id=$1 AND tenant_id=$2 AND user_id=$3 AND session_id=$4 ORDER BY recorded_at,operation_id LIMIT 1024`, c.DrillID, owner.TenantID, owner.UserID, sid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []traffic.ToolReceipt
	for rows.Next() {
		r := traffic.ToolReceipt{Compartment: c, SessionID: sid}
		if err := rows.Scan(&r.RunID, &r.OperationID, &r.ToolName, &r.Arguments, &r.Result, &r.RecordedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
