package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/runqueue"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const pgNonterminal = runqueue.Nonterminal

const pgNotPending = "NOT EXISTS(SELECT 1 FROM session_turn_queue q WHERE q.id=r.id AND q.status='PENDING')"

func pgActiveTurn(ctx context.Context, tx *sql.Tx, sid string) (contracts.Run, error) {
	// The active checkpoint may be large; a steer needs only its binding and policy.
	var r contracts.Run
	err := tx.QueryRowContext(ctx, "SELECT r.id,r.session_id,r.status,r.run_overrides,jsonb_build_object('parent_grant',r.input->'parent_grant','participant',r.input->'participant') FROM agent_runs r WHERE r.session_id=$1 AND r.run_kind='TURN' AND "+pgNonterminal+" AND "+pgNotPending+" ORDER BY r.enqueue_no LIMIT 1", sid).Scan(&r.ID, &r.SessionID, &r.Status, &r.Overrides, &r.Input)
	return r, pgError(err)
}

func pgAdmitTurn(ctx context.Context, tx *sql.Tx, r contracts.Run, explicit bool, in contracts.QueueContent) error {
	if err := runqueue.Admit(ctx, tx, r.SessionID, r.ID, in.Text, explicit); err != nil {
		return pgError(err)
	}
	if in.InboxApproval != nil {
		return pgApproveInbox(ctx, tx, r, in)
	}
	return nil
}

const pgQueueCols = "q.id,q.session_id,q.position,q.content,q.status,COALESCE(jsonb_array_length(NULLIF(COALESCE(r.input->'Images',r.input->'images'),'null'::jsonb)),0)"

const pgQueueFrom = " FROM session_turn_queue q JOIN agent_runs r ON r.id=q.id "

func scanQueue(row scanner) (contracts.QueueItem, error) {
	var q contracts.QueueItem
	err := row.Scan(&q.ID, &q.SessionID, &q.Position, &q.Text, &q.Status, &q.AttachmentCount)
	return q, pgError(err)
}

func pgQueueItem(ctx context.Context, tx *sql.Tx, sid, id string) (contracts.QueueItem, error) {
	if !contracts.ValidID(id) {
		return contracts.QueueItem{}, contracts.ErrNotFound
	}
	return scanQueue(tx.QueryRowContext(ctx, "SELECT "+pgQueueCols+pgQueueFrom+" WHERE q.session_id=$1 AND q.id=$2", sid, id))
}

// Mutations of queue positions, promotion and arrival order serialize on the scoped session row.
func queueTx[T any](ctx context.Context, p *Postgres, o api.Scope, sid string, fn func(*sql.Tx) (T, error)) (T, error) {
	var zero T
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if _, err := pgSession(ctx, tx, o, sid, " FOR NO KEY UPDATE"); err != nil {
		return zero, err
	}
	v, err := fn(tx)
	if err != nil {
		return zero, err
	}
	return v, pgError(tx.Commit())
}

func (p *Postgres) ListQueue(ctx context.Context, o api.Scope, sid string) ([]contracts.QueueItem, error) {
	if err := pgAuthorizeHistory(ctx, p.db, o, sid); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, "SELECT "+pgQueueCols+pgQueueFrom+" WHERE q.session_id=$1 AND q.status='PENDING' ORDER BY q.position,q.id", sid)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := []contracts.QueueItem{}
	for rows.Next() {
		q, err := scanQueue(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func (p *Postgres) EditQueue(ctx context.Context, o api.Scope, sid, id string, patch contracts.QueuePatch) (contracts.QueueItem, error) {
	return queueTx(ctx, p, o, sid, func(tx *sql.Tx) (contracts.QueueItem, error) {
		q, err := pgQueueItem(ctx, tx, sid, id)
		if err != nil {
			return q, err
		}
		if q.Status != "PENDING" {
			return q, api.ErrConflict
		}
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM session_turn_queue WHERE session_id=$1 AND status='PENDING'", sid).Scan(&count); err != nil {
			return q, pgError(err)
		}
		if err := contracts.ValidatePatch(q, count, patch); err != nil {
			return q, err
		}
		if patch.Unchanged(q) {
			return q, nil
		}
		if patch.Text != nil && *patch.Text != q.Text {
			var committed bool
			if err := tx.QueryRowContext(ctx, "SELECT origin_event_seq IS NOT NULL OR input ? 'inbox_approval' OR input ? 'call_handoff' FROM agent_runs WHERE id=$1", id).Scan(&committed); err != nil {
				return q, pgError(err)
			}
			if committed {
				return q, api.ErrConflict
			}
		}
		if patch.Position != nil && *patch.Position != q.Position {
			_, err := tx.ExecContext(ctx, `UPDATE session_turn_queue SET position=CASE WHEN id=$2 THEN $4::integer WHEN $4::integer < $3::integer THEN position+1 ELSE position-1 END
 WHERE session_id=$1 AND status='PENDING' AND position BETWEEN least($3::integer,$4::integer) AND greatest($3::integer,$4::integer)`, sid, id, q.Position, *patch.Position)
			if err != nil {
				return q, pgError(err)
			}
			q.Position = *patch.Position
		}
		if patch.Text != nil && *patch.Text != q.Text {
			if _, err := tx.ExecContext(ctx, "UPDATE session_turn_queue SET content=$2 WHERE id=$1", id, *patch.Text); err != nil {
				return q, pgError(err)
			}
			q.Text = *patch.Text
		}
		r := contracts.Run{ID: id, SessionID: sid}
		return q, pgRunEvent(ctx, tx, r, contracts.QueueEvent(r, id, "PENDING"))
	})
}

func pgTakeQueue(ctx context.Context, tx *sql.Tx, q contracts.QueueItem, status string) error {
	if _, err := tx.ExecContext(ctx, "UPDATE session_turn_queue SET status=$2 WHERE id=$1", q.ID, status); err != nil {
		return pgError(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE session_turn_queue SET position=position-1 WHERE session_id=$1 AND status='PENDING' AND position>$2", q.SessionID, q.Position); err != nil {
		return pgError(err)
	}
	r := contracts.Run{ID: q.ID, SessionID: q.SessionID}
	return pgRunEvent(ctx, tx, r, contracts.QueueEvent(r, q.ID, status))
}

func pgCancelReserved(ctx context.Context, tx *sql.Tx, id string) (contracts.Run, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE agent_runs SET status='CANCELED',checkpoint=`+pgClearReplay+`,lease_epoch=lease_epoch+1,lease_owner=NULL,lease_expires_at=NULL,wake_at=NULL,updated_at=clock_timestamp() WHERE id=$1`, id); err != nil {
		return contracts.Run{}, pgError(err)
	}
	r, err := pgRunByID(ctx, tx, id)
	if err != nil {
		return r, err
	}
	return r, pgRunEvent(ctx, tx, r, contracts.RunStatusEvent(r))
}

func (p *Postgres) DeleteQueue(ctx context.Context, o api.Scope, sid, id string) error {
	canceled, err := queueTx(ctx, p, o, sid, func(tx *sql.Tx) (contracts.Run, error) {
		q, err := pgQueueItem(ctx, tx, sid, id)
		if err != nil {
			return contracts.Run{}, err
		}
		if q.Status == "DELETED" {
			return contracts.Run{}, nil
		}
		if q.Status != "PENDING" {
			return contracts.Run{}, api.ErrConflict
		}
		if err := pgTakeQueue(ctx, tx, q, "DELETED"); err != nil {
			return contracts.Run{}, err
		}
		return pgCancelReserved(ctx, tx, id)
	})
	if err == nil {
		recordTerminal(ctx, canceled)
	}
	return err
}

func pgEndTurn(ctx context.Context, tx *sql.Tx, r contracts.Run) error {
	rows, err := tx.QueryContext(ctx, "UPDATE steer_inbox SET status='EXPIRED' WHERE run_id=$1 AND status='PENDING' RETURNING "+pgSteerCols, r.ID)
	if err != nil {
		return pgError(err)
	}
	var expired []contracts.SteerItem
	for rows.Next() {
		s, err := scanSteer(rows)
		if err != nil {
			rows.Close()
			return err
		}
		expired = append(expired, s)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return pgError(err)
	}
	for _, s := range expired {
		if err := pgRunEvent(ctx, tx, r, contracts.SteerEvent(s, 0)); err != nil {
			return err
		}
	}
	var active bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM agent_runs r WHERE session_id=$1 AND "+runqueue.BlocksTurn+" AND "+pgNotPending+")", r.SessionID).Scan(&active); err != nil {
		return pgError(err)
	}
	if active {
		return nil
	}
	q, err := scanQueue(tx.QueryRowContext(ctx, "SELECT "+pgQueueCols+pgQueueFrom+" WHERE q.session_id=$1 AND q.status='PENDING' ORDER BY q.position,q.id LIMIT 1", r.SessionID))
	if errors.Is(err, contracts.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return pgTakeQueue(ctx, tx, q, "DISPATCHED")
}

func (p *Postgres) CancelTurn(ctx context.Context, o api.Scope, id string, clearQueue bool) (contracts.Run, error) {
	// Active worker lock order is run, then session. A pending reservation can
	// only change under the session lock and is never claimed by the worker.
	for {
		out, retry, err := p.cancelTurn(ctx, o, id, clearQueue)
		if err != nil || !retry {
			return out, err
		}
	}
}

func (p *Postgres) cancelTurn(ctx context.Context, o api.Scope, id string, clearQueue bool) (contracts.Run, bool, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.Run{}, false, err
	}
	defer tx.Rollback()
	r, err := pgReadRun(ctx, tx, o, id, false)
	if err != nil {
		return r, false, err
	}
	if contracts.TerminalRun(r.Status) {
		return r, false, nil
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM session_turn_queue WHERE id=$1 AND status='PENDING')", id).Scan(&pending); err != nil {
		return r, false, pgError(err)
	}
	if !pending {
		r, err = pgReadRun(ctx, tx, o, id, true)
		if err != nil || contracts.TerminalRun(r.Status) {
			return r, false, err
		}
	}
	if _, err := pgSession(ctx, tx, o, r.SessionID, " FOR UPDATE"); err != nil {
		return r, false, err
	}
	if pending {
		q, err := pgQueueItem(ctx, tx, r.SessionID, id)
		if err != nil {
			return r, false, err
		}
		if q.Status != "PENDING" {
			return r, true, nil
		}
		if err := pgTakeQueue(ctx, tx, q, "DELETED"); err != nil {
			return r, false, err
		}
	}
	var canceled []string
	if clearQueue {
		if actor, ok := api.InitiatingParticipant(ctx); ok {
			var foreign bool
			err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM session_turn_queue q JOIN agent_runs r ON r.id=q.id WHERE q.session_id=$1 AND q.status='PENDING' AND ((r.input->'participant'->>'actor_id') IS DISTINCT FROM $2 OR (r.input->'participant'->>'actor_type') IS DISTINCT FROM $3))`, r.SessionID, actor.ActorID, actor.ActorType).Scan(&foreign)
			if err != nil {
				return r, false, pgError(err)
			}
			if foreign {
				return r, false, api.ErrForbidden
			}
		}
		rows, err := tx.QueryContext(ctx, "SELECT id FROM session_turn_queue WHERE session_id=$1 AND status='PENDING' ORDER BY position", r.SessionID)
		if err != nil {
			return r, false, pgError(err)
		}
		var ids []string
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return r, false, err
			}
			ids = append(ids, k)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return r, false, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE session_turn_queue SET status='DELETED' WHERE session_id=$1 AND status='PENDING'", r.SessionID); err != nil {
			return r, false, pgError(err)
		}
		for _, k := range ids {
			c, err := pgCancelReserved(ctx, tx, k)
			if err != nil {
				return r, false, err
			}
			if err := pgRunEvent(ctx, tx, c, contracts.QueueEvent(c, k, "DELETED")); err != nil {
				return r, false, err
			}
			if telemetry.Enabled() {
				canceled = append(canceled, c.Origin)
			}
		}
	}
	r, err = pgCancelReserved(ctx, tx, id)
	if err != nil {
		return r, false, err
	}
	if err := pgEndTurn(ctx, tx, r); err != nil {
		return r, false, err
	}
	if err := tx.Commit(); err != nil {
		return r, false, pgError(err)
	}
	recordTerminal(ctx, r)
	if contracts.LiveAccounting(r.Owner) {
		for _, origin := range canceled {
			telemetry.RecordRun(ctx, r.BoundAgentID, origin, string(contracts.RunCanceled))
		}
	}
	return r, false, nil
}

const pgSteerCols = "id,session_id,run_id,content,status"

func scanSteer(row scanner) (contracts.SteerItem, error) {
	var s contracts.SteerItem
	err := row.Scan(&s.ID, &s.SessionID, &s.RunID, &s.Text, &s.Status)
	return s, pgError(err)
}

func pgAddSteer(ctx context.Context, tx *sql.Tx, sid, id, text string, images []api.Attachment, queued *contracts.Run) (contracts.SteerItem, error) {
	s, err := scanSteer(tx.QueryRowContext(ctx, "SELECT "+pgSteerCols+" FROM steer_inbox WHERE session_id=$1 AND id=$2", sid, id))
	if err == nil {
		if actor, ok := api.InitiatingParticipant(ctx); ok {
			var allowed bool
			if e := tx.QueryRowContext(ctx, "SELECT (input->'participant'->>'actor_id') IS NOT DISTINCT FROM $2 AND (input->'participant'->>'actor_type') IS NOT DISTINCT FROM $3 FROM agent_runs WHERE id=$1", s.RunID, actor.ActorID, actor.ActorType).Scan(&allowed); e != nil {
				return s, pgError(e)
			}
			if !allowed {
				return s, api.ErrForbidden
			}
		}
		if s.Text != text {
			return s, api.ErrConflict
		}
		return s, nil
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return s, err
	}
	r, err := pgActiveTurn(ctx, tx, sid)
	if errors.Is(err, contracts.ErrNotFound) || err == nil && !contracts.Steerable(r) {
		return s, api.ErrConflict
	}
	if err != nil {
		return s, err
	}
	if queued != nil && !contracts.CanPromote(*queued, r) {
		return s, api.ErrConflict
	}
	if !r.AllowsInitiatingActor(ctx) {
		return s, api.ErrForbidden
	}
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM steer_inbox WHERE run_id=$1 AND status='PENDING'", r.ID).Scan(&n); err != nil {
		return s, pgError(err)
	}
	if n >= contracts.MaxPendingTurns {
		return s, api.ErrConflict
	}
	img, _ := json.Marshal(images)
	var selection any
	if queued != nil {
		if selected := contracts.ContentOf(*queued).CanvasSelection; selected != nil {
			raw, err := json.Marshal(selected)
			if err != nil {
				return s, err
			}
			selection = string(raw)
		}
	}
	return scanSteer(tx.QueryRowContext(ctx, "INSERT INTO steer_inbox(id,session_id,run_id,content,attachments,canvas_selection) VALUES($1,$2,$3,$4,$5,$6) RETURNING "+pgSteerCols, id, sid, r.ID, text, string(img), selection))
}

func (p *Postgres) AddSteer(ctx context.Context, o api.Scope, sid, key, text string) (contracts.SteerItem, error) {
	if err := contracts.ValidateSteer(key, text); err != nil {
		return contracts.SteerItem{}, err
	}
	return queueTx(ctx, p, o, sid, func(tx *sql.Tx) (contracts.SteerItem, error) {
		return pgAddSteer(ctx, tx, sid, contracts.SteerID("steer", o, sid, key), text, nil, nil)
	})
}

func (p *Postgres) PromoteQueue(ctx context.Context, o api.Scope, sid, id string) (contracts.SteerItem, error) {
	var canceled contracts.Run
	item, err := queueTx(ctx, p, o, sid, func(tx *sql.Tx) (contracts.SteerItem, error) {
		q, err := pgQueueItem(ctx, tx, sid, id)
		if err != nil {
			return contracts.SteerItem{}, err
		}
		if q.Status != "PENDING" && q.Status != "PROMOTED" {
			return contracts.SteerItem{}, api.ErrConflict
		}
		r, err := pgRunByID(ctx, tx, id)
		if err != nil {
			return contracts.SteerItem{}, err
		}
		s, err := pgAddSteer(ctx, tx, sid, contracts.SteerID("promote", o, sid, id), q.Text, contracts.ContentOf(r).Images, &r)
		if err != nil || q.Status == "PROMOTED" {
			return s, err
		}
		if err := pgTakeQueue(ctx, tx, q, "PROMOTED"); err != nil {
			return s, err
		}
		canceled, err = pgCancelReserved(ctx, tx, id)
		return s, err
	})
	if err == nil {
		recordTerminal(ctx, canceled)
	}
	return item, err
}

func (p *Postgres) DrainSteers(ctx context.Context, claim contracts.Run) ([]contracts.AppliedSteer, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	r, err := pgLockLease(ctx, tx, claim)
	if err != nil {
		return nil, err
	}
	if r.CheckpointStep != claim.CheckpointStep {
		return nil, contracts.ErrStaleLeaseFence
	}
	sess, err := pgSession(ctx, tx, r.Owner, r.SessionID, " FOR UPDATE")
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+pgSteerCols+",attachments,canvas_selection,COALESCE(event_seq,0) FROM steer_inbox WHERE run_id=$1 AND (status='PENDING' OR (status='APPLIED' AND applied_step=$2)) ORDER BY arrival", r.ID, r.CheckpointStep)
	if err != nil {
		return nil, pgError(err)
	}
	type entry struct {
		contracts.SteerItem
		images    []api.Attachment
		selection *canvas.Selection
		seq       uint64
	}
	entries := []entry{}
	for rows.Next() {
		var e entry
		var raw, selection []byte
		if err := rows.Scan(&e.ID, &e.SessionID, &e.RunID, &e.Text, &e.Status, &raw, &selection, &e.seq); err != nil {
			rows.Close()
			return nil, err
		}
		if err := json.Unmarshal(raw, &e.images); err != nil {
			rows.Close()
			return nil, err
		}
		if selection != nil {
			if err := json.Unmarshal(selection, &e.selection); err != nil {
				rows.Close()
				return nil, err
			}
		}
		entries = append(entries, e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	var out []contracts.AppliedSteer
	for _, s := range entries {
		e := contracts.SteerCanonical(r, s.SteerItem, s.images)
		if s.Status == "APPLIED" {
			e.Seq = s.seq
			out = append(out, contracts.AppliedSteer{SessionEvent: e, CanvasSelection: s.selection})
			continue
		}
		e, err = pgAppendInTx(ctx, tx, sess, e, sess.LastSeq)
		if err != nil {
			return nil, err
		}
		if e.Seq != sess.LastSeq+1 {
			return nil, api.ErrConflict
		}
		sess.LastSeq = e.Seq
		if _, err = tx.ExecContext(ctx, "UPDATE steer_inbox SET status='APPLIED',applied_step=$2,event_seq=$3 WHERE id=$1", s.ID, r.CheckpointStep, e.Seq); err != nil {
			return nil, pgError(err)
		}
		s.Status = "APPLIED"
		if err := pgRunEvent(ctx, tx, r, contracts.SteerEvent(s.SteerItem, e.Seq)); err != nil {
			return nil, err
		}
		out = append(out, contracts.AppliedSteer{SessionEvent: e, CanvasSelection: s.selection})
	}
	if err := pgCheckExpiry(ctx, tx, r.LeaseExpiresAt); err != nil {
		return nil, err
	}
	return out, pgError(tx.Commit())
}
