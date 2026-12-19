package pgstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) RecordDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *contracts.Run) (json.RawMessage, error) {
	if !json.Valid(r.Result) {
		return nil, api.ErrInvalid
	}
	if err := contracts.ValidateDrillTool(ctx, r, claim); err != nil {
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
	err = tx.QueryRowContext(ctx, put, r.DrillID, r.TenantID, r.UserID, r.SessionID, r.RunID, r.OperationID, r.ToolName, string(r.Arguments), string(r.Result), contracts.TenantDigest(r.TenantID)).Scan(&out)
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

func (p *Postgres) LookupDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *contracts.Run) (json.RawMessage, error) {
	if err := contracts.ValidateDrillTool(ctx, r, claim); err != nil {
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
