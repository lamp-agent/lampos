package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

const mediaJobColumns = `j.operation_key,j.run_id,j.session_id,j.tenant_subject,j.user_subject,j.agent_id,j.agent_version,j.tool_call_id,j.step_no,j.provider_route,j.provider_job_id,j.poll_token,j.attempts,j.created_at`

func (p *Postgres) ClaimMediaJob(ctx context.Context, ttl time.Duration) (*contracts.MediaJob, error) {
	if ttl < time.Second || ttl > 5*time.Minute {
		return nil, api.ErrInvalid
	}
	// Lock the queue row only. A canceled run is checked again before I/O and
	// before completing; all completion paths lock the run before the job.
	lane := contracts.WorkerCompartment(ctx)
	var j contracts.MediaJob
	err := p.db.QueryRowContext(ctx, `WITH due AS (SELECT j.operation_key FROM pending_media_jobs j JOIN agent_runs r ON r.id=j.run_id
 WHERE `+pgWorkerScope+` AND j.state='PENDING' AND r.status='WAITING_REMOTE_JOB' AND r.pending_remote_job_id=j.operation_key
 AND next_poll_at<=clock_timestamp() AND (poll_until IS NULL OR poll_until<=clock_timestamp())
 ORDER BY next_poll_at,j.operation_key LIMIT 1 FOR UPDATE OF j SKIP LOCKED)
 UPDATE pending_media_jobs j SET poll_token=$4,poll_until=clock_timestamp()+$5*interval '1 millisecond',attempts=attempts+1 FROM due
 WHERE j.operation_key=due.operation_key RETURNING `+mediaJobColumns, lane.Class, lane.TenantID, lane.UserID, contracts.NewID(), ttl.Milliseconds()).Scan(&j.Operation, &j.RunID, &j.SessionID, &j.Owner.TenantID, &j.Owner.UserID, &j.AgentID, &j.AgentVersion, &j.ToolCallID, &j.StepNo, &j.Route, &j.ProviderJobID, &j.PollToken, &j.Attempts, &j.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, pgError(err)
	}
	return &j, nil
}

func (p *Postgres) CheckMediaClaim(ctx context.Context, j contracts.MediaJob) error {
	if !contracts.MayWorkFor(ctx, j.Owner) {
		return contracts.ErrStaleLeaseFence
	}
	var ok bool
	err := p.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pending_media_jobs j JOIN agent_runs r ON r.id=j.run_id WHERE
 j.operation_key=$1 AND j.run_id=$2 AND j.session_id=$3 AND j.tenant_subject=$4 AND j.user_subject=$5 AND j.poll_token=$6
 AND j.state='PENDING' AND j.poll_until>clock_timestamp() AND r.status='WAITING_REMOTE_JOB' AND r.pending_remote_job_id=j.operation_key)`, j.Operation, j.RunID, j.SessionID, j.Owner.TenantID, j.Owner.UserID, j.PollToken).Scan(&ok)
	if err != nil {
		return pgError(err)
	}
	if !ok {
		return contracts.ErrStaleLeaseFence
	}
	return nil
}

func (p *Postgres) SettleMediaJob(ctx context.Context, j contracts.MediaJob, result json.RawMessage, delay time.Duration) error {
	if !contracts.MayWorkFor(ctx, j.Owner) {
		return contracts.ErrStaleLeaseFence
	}
	if !contracts.ValidMediaSettle(result, delay) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id string
	err = tx.QueryRowContext(ctx, `SELECT id FROM agent_runs WHERE id=$1 AND session_id=$2 AND status='WAITING_REMOTE_JOB' AND pending_remote_job_id=$3 FOR UPDATE`, j.RunID, j.SessionID, j.Operation).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrStaleLeaseFence
	}
	if err != nil {
		return pgError(err)
	}
	var data any
	state := "PENDING"
	if len(result) > 0 {
		data = string(result)
		state = "DONE"
	}
	updates, err := tx.ExecContext(ctx, `UPDATE pending_media_jobs SET poll_token=NULL,poll_until=NULL,next_poll_at=clock_timestamp()+$8*interval '1 millisecond',state=$7,result=$9::jsonb
 WHERE operation_key=$1 AND run_id=$2 AND session_id=$3 AND tenant_subject=$4 AND user_subject=$5 AND poll_token=$6 AND state='PENDING' AND poll_until>clock_timestamp()`, j.Operation, j.RunID, j.SessionID, j.Owner.TenantID, j.Owner.UserID, j.PollToken, state, delay.Milliseconds(), data)
	if err != nil {
		return pgError(err)
	}
	if n, e := updates.RowsAffected(); e != nil || n != 1 {
		return contracts.ErrStaleLeaseFence
	}
	if state == "DONE" {
		if _, err = tx.ExecContext(ctx, `UPDATE agent_runs SET status='QUEUED',updated_at=clock_timestamp() WHERE id=$1`, j.RunID); err != nil {
			return pgError(err)
		}
		r, e := pgRunByID(ctx, tx, j.RunID)
		if e != nil {
			return e
		}
		if e = pgRunEvent(ctx, tx, r, contracts.RunStatusEvent(r)); e != nil {
			return e
		}
	}
	return pgError(tx.Commit())
}

func (p *Postgres) MediaResult(ctx context.Context, r contracts.Run, key string) (json.RawMessage, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, r)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT result FROM pending_media_jobs WHERE operation_key=$1 AND run_id=$2 AND session_id=$3 AND tenant_subject=$4 AND user_subject=$5 AND state='DONE'`, key, locked.ID, locked.SessionID, locked.Owner.TenantID, locked.Owner.UserID).Scan(&data)
	if err != nil {
		return nil, pgError(err)
	}
	return json.RawMessage(data), nil
}

func recordGeneration(ctx context.Context, tx *sql.Tx, sid, id string) error {
	g, ok := artifacts.GenerationFromContext(ctx)
	if !ok {
		return nil
	}
	const insert = "INSERT INTO media_generation_receipts(session_id,operation_hash,request_hash,artifact_id) VALUES($1,$2,$3,$4) ON CONFLICT(session_id,operation_hash) DO NOTHING"
	if _, err := tx.ExecContext(ctx, insert, sid, g.OperationHash, g.RequestHash, id); err != nil {
		return pgError(err)
	}
	var same bool
	if err := tx.QueryRowContext(ctx, "SELECT artifact_id=$1 AND request_hash=$2 FROM media_generation_receipts WHERE session_id=$3 AND operation_hash=$4 FOR SHARE", id, g.RequestHash, sid, g.OperationHash).Scan(&same); err != nil {
		return pgError(err)
	}
	if !same {
		return api.ErrConflict
	}
	return nil
}

func (p *Postgres) HasMediaReceipt(ctx context.Context, o api.Scope, sid, id string) (bool, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = pgSession(ctx, tx, o, sid, ""); err != nil {
		return false, err
	}
	var ok bool
	err = tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM media_generation_receipts WHERE session_id=$1 AND artifact_id=$2)", sid, id).Scan(&ok)
	return ok, err
}

func (p *Postgres) GenerationID(ctx context.Context, o api.Scope, sid string, g artifacts.Generation) (string, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = pgSession(ctx, tx, o, sid, ""); err != nil {
		return "", err
	}
	var id, request string
	err = tx.QueryRowContext(ctx, "SELECT artifact_id,request_hash FROM media_generation_receipts WHERE session_id=$1 AND operation_hash=$2", sid, g.OperationHash).Scan(&id, &request)
	if errors.Is(err, sql.ErrNoRows) {
		return "", artifacts.ErrNotFound
	}
	if err != nil {
		return "", pgError(err)
	}
	if request != g.RequestHash {
		return "", api.ErrConflict
	}
	return id, nil
}
