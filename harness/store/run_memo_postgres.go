package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
)

const pgInnerGroup = "run_id=$1 AND model_step=$2 AND outer_call_id=$3"
const pgInnerRow = pgInnerGroup + " AND call_index=$4"

func (p *Postgres) withStepLease(ctx context.Context, claim Run, f func(*sql.Tx, Run) error) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locked, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return err
	}
	if locked.CheckpointStep != claim.CheckpointStep {
		return api.ErrConflict
	}
	if _, err := pgSession(ctx, tx, locked.Owner, locked.SessionID, " FOR SHARE"); err != nil {
		if errors.Is(err, ErrNotFound) {
			return ErrStaleLeaseFence
		}
		return err
	}
	if err := f(tx, locked); err != nil {
		return err
	}
	if err := pgCheckExpiry(ctx, tx, locked.LeaseExpiresAt); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func pgInnerReceipt(ctx context.Context, tx *sql.Tx, runID string, call InnerCall, fp string) (innerMemoRecord, bool, error) {
	var r innerMemoRecord
	var out []byte
	err := tx.QueryRowContext(ctx, `SELECT encode(fingerprint,'hex'),output,is_error,dispatch_epoch,retry_authorized FROM run_inner_calls WHERE `+pgInnerRow,
		runID, call.ModelStep, call.OuterCallID, call.Index).Scan(&r.fingerprint, &out, &r.result.IsError, &r.dispatchEpoch, &r.retryAuthorized)
	if errors.Is(err, sql.ErrNoRows) {
		return innerMemoRecord{}, false, nil
	}
	if err != nil {
		return innerMemoRecord{}, false, pgError(err)
	}
	if r.fingerprint != fp {
		return innerMemoRecord{}, false, api.ErrConflict
	}
	r.result.Output = out
	return r, true, nil
}

func (p *Postgres) BeginInnerCall(ctx context.Context, claim Run, call InnerCall) (InnerCallResult, bool, error) {
	fp := InnerCallFingerprint(call)
	if fp == "" {
		return InnerCallResult{}, false, api.ErrInvalid
	}
	var result InnerCallResult
	var fresh bool
	err := p.withStepLease(ctx, claim, func(tx *sql.Tx, locked Run) error {
		old, exists, err := pgInnerReceipt(ctx, tx, claim.ID, call, fp)
		if err != nil {
			return err
		}
		if exists {
			if old.retryAuthorized {
				_, err = tx.ExecContext(ctx, `UPDATE run_inner_calls SET retry_authorized=false,dispatch_epoch=$5 WHERE `+pgInnerRow,
					claim.ID, call.ModelStep, call.OuterCallID, call.Index, claim.LeaseEpoch)
				fresh = err == nil
				return pgError(err)
			}
			result = old.result
			return nil
		}
		if call.Index > 1 {
			var complete bool
			err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM run_inner_calls WHERE `+pgInnerRow+` AND output IS NOT NULL)`,
				claim.ID, call.ModelStep, call.OuterCallID, call.Index-1).Scan(&complete)
			if err != nil {
				return pgError(err)
			}
			if !complete {
				return api.ErrConflict
			}
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO run_inner_calls(run_id,model_step,outer_call_id,call_index,fingerprint,effect_class,idempotency_key,dispatch_epoch)
			VALUES($1,$2,$3,$4,decode($5,'hex'),$6,$7,$8)`, claim.ID, call.ModelStep, call.OuterCallID, call.Index, fp, call.SideEffectClass, call.IdempotencyKey, claim.LeaseEpoch)
		fresh = err == nil
		return pgError(err)
	})
	if err != nil {
		return InnerCallResult{}, false, err
	}
	return result, fresh, nil
}

func (p *Postgres) CompleteInnerCall(ctx context.Context, claim Run, call InnerCall, output json.RawMessage, isError bool) error {
	fp := InnerCallFingerprint(call)
	if fp == "" || !validInnerOutput(output) {
		return api.ErrInvalid
	}
	return p.withStepLease(ctx, claim, func(tx *sql.Tx, locked Run) error {
		old, exists, err := pgInnerReceipt(ctx, tx, claim.ID, call, fp)
		if err != nil {
			return err
		}
		if !exists {
			return api.ErrConflict
		}
		if old.result.Output != nil {
			if old.result.IsError != isError || !bytes.Equal(old.result.Output, output) {
				return api.ErrConflict
			}
			return nil
		}
		if old.retryAuthorized || (call.SideEffectClass == string(api.ExternalMutation) && old.dispatchEpoch != claim.LeaseEpoch && !rejectedInnerReceipt(locked, call, output, isError)) {
			return api.ErrConflict
		}
		var size int64
		err = tx.QueryRowContext(ctx, `SELECT coalesce(sum(octet_length(output)),0) FROM run_inner_calls WHERE `+pgInnerGroup,
			claim.ID, call.ModelStep, call.OuterCallID).Scan(&size)
		if err != nil {
			return pgError(err)
		}
		if size+int64(len(output)) > maxInnerBytes {
			return api.ErrInvalid
		}
		_, err = tx.ExecContext(ctx, `UPDATE run_inner_calls SET output=$5,is_error=$6 WHERE `+pgInnerRow,
			claim.ID, call.ModelStep, call.OuterCallID, call.Index, []byte(output), isError)
		return pgError(err)
	})
}

func (p *Postgres) CheckInnerCallCount(ctx context.Context, claim Run, modelStep int, outerCallID string, count int) error {
	if !validInnerGroup(modelStep, outerCallID) || count < 0 || count > maxInnerCalls {
		return api.ErrInvalid
	}
	return p.withStepLease(ctx, claim, func(tx *sql.Tx, locked Run) error {
		var total, complete int
		err := tx.QueryRowContext(ctx, `SELECT count(*),count(output) FROM run_inner_calls WHERE `+pgInnerGroup,
			claim.ID, modelStep, outerCallID).Scan(&total, &complete)
		if err != nil {
			return pgError(err)
		}
		if total != count || complete != count {
			return api.ErrConflict
		}
		return nil
	})
}

// The approval transaction holds the scoped waiting run FOR UPDATE. The
// predicate also checks the journal against the checkpoint's mutation proof.
func pgRearmInnerCall(ctx context.Context, tx *sql.Tx, runID string, modelStep int, outerID string, index int, fingerprint string) error {
	if !innerDigest(fingerprint) {
		return api.ErrConflict
	}
	row, err := tx.ExecContext(ctx, `UPDATE run_inner_calls SET retry_authorized=true WHERE `+pgInnerRow+` AND fingerprint=decode($5,'hex')
		AND effect_class='EXTERNAL_MUTATION' AND output IS NULL AND NOT retry_authorized
		AND NOT EXISTS (SELECT 1 FROM run_inner_calls WHERE `+pgInnerGroup+` AND call_index>$4)`, runID, modelStep, outerID, index, fingerprint)
	if err != nil {
		return pgError(err)
	}
	n, err := row.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrConflict
	}
	return nil
}
