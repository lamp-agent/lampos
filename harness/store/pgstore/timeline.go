package pgstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

var _ rewind.TimelineStore = (*Postgres)(nil)

func (p *Postgres) loadOperation(ctx context.Context, tx *sql.Tx, session, id string) (rewind.Operation, string, error) {
	var op rewind.Operation
	var body, result []byte
	var hash string
	q := "SELECT request_hash,request_json,stage,result_json,COALESCE(safety_checkpoint_id::text,''),created_at,updated_at FROM session_timeline_operations WHERE session_id=@ AND operation_id=?"
	err := tx.QueryRowContext(ctx, bindTimelineQuery(q), session, id).Scan(&hash, &body, &op.Stage, &result, &op.SafetyCheckpointID, &op.CreatedAt, &op.UpdatedAt)
	if err != nil {
		return op, "", pgError(err)
	}
	if err = json.Unmarshal(body, &op.Request); err != nil {
		return op, "", err
	}
	if len(result) > 0 {
		if err = json.Unmarshal(result, &op.Checkpoint); err != nil {
			return op, "", err
		}
	}
	return op, hash, nil
}

func (p *Postgres) TimelineOperation(ctx context.Context, o api.Scope, session, id string) (rewind.Operation, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return rewind.Operation{}, err
	}
	defer tx.Rollback()
	if _, err = pgSession(ctx, tx, o, session, ""); err != nil {
		return rewind.Operation{}, err
	}
	op, _, err := p.loadOperation(ctx, tx, session, id)
	return op, err
}

func (p *Postgres) BeginTimeline(ctx context.Context, o api.Scope, req rewind.Request) (rewind.Operation, error) {
	if err := req.Validate(); err != nil {
		return rewind.Operation{}, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return rewind.Operation{}, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, req.SessionID, " FOR UPDATE")
	if err != nil {
		return rewind.Operation{}, err
	}
	if !contracts.TimelineEligible(s) {
		return rewind.Operation{}, api.ErrForbidden
	}
	body, err := json.Marshal(req)
	if err != nil {
		return rewind.Operation{}, err
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	ex, oldHash, err := p.loadOperation(ctx, tx, s.ID, req.OperationID)
	if err == nil {
		if hash != oldHash {
			return rewind.Operation{}, api.ErrConflict
		}
		return ex, nil
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return rewind.Operation{}, err
	}
	if req.ExpectedRevision != nil && *req.ExpectedRevision != s.LineageRevision || req.ExpectedHeadSeqNo != nil && *req.ExpectedHeadSeqNo != s.ActiveHead() {
		return rewind.Operation{}, api.ErrConflict
	}
	if err = timelineWriteAllowed(ctx, tx, s.ID); err != nil {
		return rewind.Operation{}, err
	}
	if err = p.currentAgent(ctx, tx, s); err != nil {
		return rewind.Operation{}, err
	}
	if req.CheckpointID == "" || req.Mode != rewind.WorkspaceOnly {
		if err = pgTimelinePoint(ctx, tx, s, req.TargetSeqNo, req.Kind == rewind.Rewind); err != nil {
			return rewind.Operation{}, err
		}
	}
	if req.Kind == rewind.Fork {
		if err = reserveSessionID(ctx, tx, s.DotID, req.ChildSessionID); err != nil {
			return rewind.Operation{}, err
		}
		var occupied bool
		err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=$1)", req.ChildSessionID).Scan(&occupied)
		if err != nil {
			return rewind.Operation{}, pgError(err)
		}
		if occupied {
			return rewind.Operation{}, api.ErrConflict
		}
	}
	var result any
	if req.WantsWorkspace() {
		cps, err := p.checkpointRowsTx(ctx, tx, s, checkpointFilter{seq: req.TargetSeqNo, exact: true, id: req.CheckpointID, limit: 1})
		if err != nil {
			return rewind.Operation{}, err
		}
		if len(cps) == 0 {
			return rewind.Operation{}, contracts.ErrNotFound
		}
		data, err := json.Marshal(cps[0])
		if err != nil {
			return rewind.Operation{}, err
		}
		result = string(data)
	}
	if err = p.idle(ctx, tx, s.ID); errors.Is(err, api.ErrConflict) {
		return rewind.Operation{}, rewind.ErrActiveRuns
	} else if err != nil {
		return rewind.Operation{}, err
	}
	q := `INSERT INTO session_timeline_operations(session_id,user_id,target_child_session_id,operation_id,request_hash,state,stage,request_json,result_json)
 SELECT s.id,d.user_id,@,?,?,'PENDING','PENDING',?,? FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=@`
	if _, err = tx.ExecContext(ctx, bindTimelineQuery(q), nilID(req.ChildSessionID), req.OperationID, hash, string(body), result, s.ID); err != nil {
		return rewind.Operation{}, pgError(err)
	}
	op, _, err := p.loadOperation(ctx, tx, s.ID, req.OperationID)
	if err != nil {
		return op, err
	}
	return op, pgError(tx.Commit())
}

func (p *Postgres) AdvanceTimeline(ctx context.Context, o api.Scope, session, id, from, to, safety string) (rewind.Operation, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return rewind.Operation{}, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, session, " FOR UPDATE")
	if err != nil {
		return rewind.Operation{}, err
	}
	op, _, err := p.loadOperation(ctx, tx, session, id)
	if err != nil {
		return op, err
	}
	if op.Stage == to && (safety == "" || op.SafetyCheckpointID == safety) {
		return op, nil
	}
	if op.Stage != from || !op.AllowsTransition(from, to) {
		return op, api.ErrConflict
	}
	if safety != "" && to != rewind.SafetySaved && safety != op.SafetyCheckpointID {
		return op, api.ErrConflict
	}
	switch to {
	case rewind.Aborted:
		if from == rewind.Forked {
			child, err := pgSession(ctx, tx, o, op.ChildSessionID, " FOR UPDATE")
			if err != nil {
				return op, err
			}
			if child.ForkedFromSessionID != s.ID || child.Kind != harness.Task {
				return op, api.ErrConflict
			}
		}
	case rewind.Forked:
		if _, err = p.forkTx(ctx, tx, s, op.ChildSessionID, op.TargetSeqNo); err != nil {
			return op, err
		}
	case rewind.SafetySaved:
		if safety != rewind.SafetyID(s.ID, id) || op.Checkpoint == nil {
			return op, api.ErrInvalid
		}
		cps, err := p.checkpointRowsTx(ctx, tx, s, checkpointFilter{id: safety, limit: 1})
		if err != nil {
			return op, err
		}
		if len(cps) != 1 || cps[0].Kind != "PRE_REWIND_SAFETY" || cps[0].SessionID != s.ID || cps[0].SeqNo != s.ActiveHead() || cps[0].TargetKind != op.Checkpoint.TargetKind || cps[0].TargetID != op.Checkpoint.TargetID {
			return op, api.ErrConflict
		}
		op.SafetyCheckpointID = safety
	case rewind.Completed:
		if op.Kind == rewind.Fork && op.ForkWorkspace {
			child, err := pgSession(ctx, tx, o, op.ChildSessionID, " FOR UPDATE")
			if err != nil {
				return op, err
			}
			cps, err := p.checkpointRowsTx(ctx, tx, child, checkpointFilter{id: rewind.SafetyID(child.ID, id), limit: 1})
			if err != nil {
				return op, err
			}
			if len(cps) != 1 || op.Checkpoint == nil || cps[0].SessionID != child.ID || cps[0].SeqNo != op.TargetSeqNo || cps[0].Kind != "STEP" || cps[0].TargetID != op.Checkpoint.TargetID || cps[0].TargetKind != op.Checkpoint.TargetKind {
				return op, api.ErrConflict
			}
		}
		if op.Kind == rewind.Rewind && op.Mode != rewind.WorkspaceOnly {
			if _, err = p.rewindTx(ctx, tx, s, op.TargetSeqNo); err != nil {
				return op, err
			}
		}
	}
	state := rewind.Pending
	if to == rewind.Completed || to == rewind.Aborted {
		state = to
	}
	if _, err = tx.ExecContext(ctx, "UPDATE session_timeline_operations SET state=$1,stage=$2,safety_checkpoint_id=$3,updated_at=clock_timestamp() WHERE session_id=$4 AND operation_id=$5", state, to, nilID(op.SafetyCheckpointID), s.ID, id); err != nil {
		return op, pgError(err)
	}
	if from == rewind.Forked && to == rewind.Aborted {
		// The database prohibits archiving a session with a pending operation.
		// Both rows stay locked until the child and terminal receipt commit together.
		if _, err := tx.ExecContext(ctx, "UPDATE sessions SET status='ARCHIVED',target_edge_device_id=NULL,target_mount_id=NULL WHERE id=$1", op.ChildSessionID); err != nil {
			return op, pgError(err)
		}
	}
	op, _, err = p.loadOperation(ctx, tx, s.ID, id)
	if err != nil {
		return op, err
	}
	return op, pgError(tx.Commit())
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
	rows, err := tx.QueryContext(ctx, "SELECT id FROM agent_runs WHERE session_id=$1 AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL') ORDER BY id LIMIT $2", sid, contracts.MaxPageSize)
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
