package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
)

type checkpointPaths struct {
	Added    []string `json:"added_paths,omitempty"`
	Modified []string `json:"modified_paths,omitempty"`
	Deleted  []string `json:"deleted_paths,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

const pgCheckpointSelect = "SELECT c.id,c.session_id,c.seq_no,COALESCE(c.run_id::text,''),c.step_no,c.kind,c.target_kind,c.target_id,c.manifest_digest,c.files_changed_count,c.lines_added,c.lines_deleted,c.details,c.created_at FROM workspace_checkpoints c "

func scanCheckpoint(row scanner) (rewind.Checkpoint, error) {
	var c rewind.Checkpoint
	var data []byte
	err := row.Scan(&c.ID, &c.SessionID, &c.SeqNo, &c.RunID, &c.StepNo, &c.Kind, &c.TargetKind, &c.TargetID, &c.ManifestDigest, &c.FilesChangedCount, &c.LinesAdded, &c.LinesDeleted, &data, &c.CreatedAt)
	if err != nil {
		return c, err
	}
	var p checkpointPaths
	if err = json.Unmarshal(data, &p); err != nil {
		return c, err
	}
	c.AddedPaths = p.Added
	c.ModifiedPaths = p.Modified
	c.DeletedPaths = p.Deleted
	c.Warnings = p.Warnings
	return c, nil
}
func pgSaveWorkspaceCheckpoint(ctx context.Context, tx *sql.Tx, o api.Scope, c rewind.Checkpoint) error {
	data, err := checkpointMetadata(&c)
	if err != nil {
		return err
	}
	s, err := pgSession(ctx, tx, o, c.SessionID, " FOR UPDATE")
	if err != nil {
		return err
	}
	// A held session accepts only its operation's pre-restore safety capture
	// or the first receipt for its newly cloned child workspace.
	var pending, stage string
	var body []byte
	err = tx.QueryRowContext(ctx, "SELECT operation_id,stage,request_json FROM session_timeline_operations WHERE (session_id=$1 OR target_child_session_id=$2) AND state='PENDING'", s.ID, s.ID).Scan(&pending, &stage, &body)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return pgError(err)
	}
	if err == nil {
		var req rewind.Request
		if err = json.Unmarshal(body, &req); err != nil {
			return err
		}
		safe := req.Kind == rewind.Rewind && req.WantsWorkspace() && req.SessionID == s.ID && stage == rewind.Pending && c.Kind == "PRE_REWIND_SAFETY"
		cloned := req.Kind == rewind.Fork && req.ForkWorkspace && req.ChildSessionID == s.ID && stage == rewind.Forked && c.Kind == "STEP"
		if !(safe || cloned) || pending != rewind.OperationID(ctx) || c.ID != rewind.SafetyID(s.ID, pending) || c.SeqNo != s.ActiveHead() {
			return api.ErrConflict
		}
	}
	if err = pgTimelinePoint(ctx, tx, s, c.SeqNo, false); err != nil {
		return err
	}
	ex, err := scanCheckpoint(tx.QueryRowContext(ctx, bindTimelineQuery(pgCheckpointSelect+" WHERE c.id=@ AND c.session_id=@"), c.ID, c.SessionID))
	if err == nil {
		ex.CreatedAt = time.Time{}
		c.CreatedAt = time.Time{}
		if reflect.DeepEqual(ex, c) {
			return nil
		}
		return api.ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return pgError(err)
	}
	q := `INSERT INTO workspace_checkpoints(id,user_id,session_id,seq_no,run_id,step_no,kind,target_kind,target_id,manifest_digest,files_changed_count,lines_added,lines_deleted,details)
 SELECT @,d.user_id,s.id,?,@,?,?,?,?,?,?,?,?,? FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=@`
	_, err = tx.ExecContext(ctx, bindTimelineQuery(q), c.ID, c.SeqNo, nilID(c.RunID), c.StepNo, c.Kind, c.TargetKind, c.TargetID, c.ManifestDigest, c.FilesChangedCount, c.LinesAdded, c.LinesDeleted, string(data), c.SessionID)
	return pgError(err)
}
func (p *Postgres) SaveCheckpoint(ctx context.Context, o api.Scope, c rewind.Checkpoint) error {
	if c.RunID != "" {
		return api.ErrForbidden
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = pgSaveWorkspaceCheckpoint(ctx, tx, o, c); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

type checkpointFilter struct {
	limit            int
	before, seq      uint64
	exact            bool
	id, kind, target string
}

func (p *Postgres) checkpointRows(ctx context.Context, o api.Scope, id string, f checkpointFilter) ([]rewind.Checkpoint, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, "")
	if err != nil {
		return nil, err
	}
	return p.checkpointRowsTx(ctx, tx, s, f)
}
func (p *Postgres) checkpointRowsTx(ctx context.Context, tx *sql.Tx, s harness.Session, f checkpointFilter) ([]rewind.Checkpoint, error) {
	// Safety receipts always remain recoverable by the owner of this exact
	// session. Inherited receipts are bounded by both sequence and fork time.
	// A branch may capture its own baseline at an inherited event (or at
	// sequence zero). Follow the checkpoint owners independently of the event
	// owners; these are not necessarily the same sessions.
	q := `WITH RECURSIVE origin(id,parent,forkpoint,own_cut,cap,frozen) AS (
 SELECT id,forked_from_session_id,fork_point_seq_no,fork_checkpoint_no,CAST(? AS BIGINT),fork_checkpoint_no FROM sessions WHERE id=@
 UNION ALL SELECT p.id,p.forked_from_session_id,p.fork_point_seq_no,p.fork_checkpoint_no,LEAST(a.cap,a.forkpoint),LEAST(a.frozen,a.own_cut)
 FROM origin a JOIN sessions p ON p.id=a.parent
 ) ` + pgCheckpointSelect + `JOIN origin a ON a.id=c.session_id JOIN sessions mine ON mine.id=@ WHERE (
 (c.session_id=mine.id AND c.kind='PRE_REWIND_SAFETY') OR
 (c.seq_no<=a.cap AND (c.session_id=mine.id OR (c.kind='STEP' AND c.receipt_no<=a.frozen)) AND
 (c.seq_no=0 OR c.seq_no>=mine.tail_start_seq_no OR EXISTS(SELECT 1 FROM session_event_segments g WHERE g.view_session_id=mine.id AND c.seq_no BETWEEN g.first_seq AND g.last_seq))))`
	args := []any{s.ActiveHead(), s.ID, s.ID}
	if f.before > 0 {
		q += " AND c.seq_no<?"
		args = append(args, f.before)
	}
	if f.exact {
		q += " AND c.seq_no=?"
		args = append(args, f.seq)
		if f.id == "" {
			q += " AND c.kind='STEP'"
		}
	}
	if f.id != "" {
		q += " AND c.id=@"
		args = append(args, f.id)
	}
	if f.kind != "" {
		q += " AND c.kind='STEP' AND c.target_kind=? AND c.target_id=? AND c.seq_no<=?"
		args = append(args, f.kind, f.target, f.seq)
	}
	q += " ORDER BY c.seq_no DESC,(c.session_id=mine.id) DESC,c.receipt_no DESC LIMIT ?"
	args = append(args, f.limit)
	rows, err := tx.QueryContext(ctx, bindTimelineQuery(q), args...)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := []rewind.Checkpoint{}
	for rows.Next() {
		c, err := scanCheckpoint(rows)
		if err != nil {
			return nil, pgError(err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
func (p *Postgres) Checkpoints(ctx context.Context, o api.Scope, id string, before uint64, limit int) ([]rewind.Checkpoint, error) {
	if err := validPage(limit); err != nil {
		return nil, err
	}
	return p.checkpointRows(ctx, o, id, checkpointFilter{before: before, limit: limit})
}
func (p *Postgres) oneCheckpoint(ctx context.Context, o api.Scope, id string, f checkpointFilter) (rewind.Checkpoint, error) {
	if f.id != "" && !validID(f.id) {
		return rewind.Checkpoint{}, api.ErrInvalid
	}
	f.limit = 1
	entries, err := p.checkpointRows(ctx, o, id, f)
	if err != nil {
		return rewind.Checkpoint{}, err
	}
	if len(entries) == 0 {
		return rewind.Checkpoint{}, ErrNotFound
	}
	return entries[0], nil
}
func (p *Postgres) ResolveCheckpoint(ctx context.Context, o api.Scope, id string, seq uint64, cp string) (rewind.Checkpoint, error) {
	return p.oneCheckpoint(ctx, o, id, checkpointFilter{seq: seq, exact: true, id: cp})
}
func (p *Postgres) WorkspaceCheckpoint(ctx context.Context, o api.Scope, id string, seq uint64, kind, target string) (rewind.Checkpoint, error) {
	return p.oneCheckpoint(ctx, o, id, checkpointFilter{seq: seq, kind: kind, target: target})
}
