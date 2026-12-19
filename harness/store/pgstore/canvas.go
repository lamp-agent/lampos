package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) advancedCanvasHead(ctx context.Context, before harness.Session) (harness.Session, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return harness.Session{}, err
	}
	defer tx.Rollback()
	current, err := pgSession(ctx, tx, before.Owner, before.ID, "")
	if err != nil {
		return harness.Session{}, err
	}
	if !contracts.CanAdvanceCanvas(before, current) {
		return harness.Session{}, api.ErrConflict
	}
	if before.LineageRevision != current.LineageRevision {
		err := pgTimelinePoint(ctx, tx, current, before.LastSeq, false)
		if err == nil {
			return harness.Session{}, api.ErrConflict
		}
		if !errors.Is(err, api.ErrInvalid) {
			return harness.Session{}, err
		}
	}
	var count uint64
	query := "SELECT count(*) FROM canvas_revisions WHERE session_id=$1 AND seq_no>$2 AND seq_no<=$3"
	if err := tx.QueryRowContext(ctx, query, before.ID, before.LastSeq, current.LastSeq).Scan(&count); err != nil {
		return harness.Session{}, pgError(err)
	}
	if count != current.LastSeq-before.LastSeq {
		return harness.Session{}, api.ErrConflict
	}
	return current, nil
}

func (p *Postgres) canvasView(s harness.Session, id string) (string, []any) {
	// The projection follows captured physical intervals, not the current state of
	// an ancestor. A rewind or divergent append therefore changes the view for
	// documents and revisions by the same rule that changes conversation history.
	q := ` FROM canvas_revisions r JOIN canvas_documents c ON c.id=r.canvas_id
 WHERE c.dot_id=@ AND c.agent_id=? AND r.seq_no<=? AND (
 EXISTS(SELECT 1 FROM sessions v WHERE v.id=@ AND r.session_id=v.id AND r.seq_no>=v.tail_start_seq_no)
 OR EXISTS(SELECT 1 FROM session_event_segments g WHERE g.view_session_id=@ AND g.source_session_id=r.session_id AND r.seq_no BETWEEN g.first_seq AND g.last_seq))`
	args := []any{s.DotID, s.AgentID, s.ActiveHead(), s.ID, s.ID}
	if id != "" {
		q += " AND c.id=@"
		args = append(args, id)
	}
	return q, args
}

func (p *Postgres) canvasDoc(ctx context.Context, tx *sql.Tx, s harness.Session, id string, rev int) (wire.Document, error) {
	q, args := p.canvasView(s, id)
	if rev > 0 {
		q += " AND r.revision=?"
		args = append(args, rev)
	}
	q = "SELECT c.title,c.kind,c.language,c.created_at,r.revision,r.author_type,r.created_at,r.content_snapshot" + q + " ORDER BY r.revision DESC LIMIT 1"
	doc := wire.Document{ID: id, SessionID: s.ID, AgentID: s.AgentID}
	err := tx.QueryRowContext(ctx, bindTimelineQuery(q), args...).Scan(&doc.Title, &doc.Kind, &doc.Language, &doc.CreatedAt, &doc.CurrentRevision, &doc.UpdatedBy, &doc.UpdatedAt, &doc.Content)
	if err != nil {
		return wire.Document{}, pgError(err)
	}
	return doc, nil
}

func (p *Postgres) readCanvasScope(ctx context.Context, o api.Scope, sid, id string, fn func(*sql.Tx, harness.Session) error) error {
	if !contracts.ValidID(id) || !contracts.ValidID(sid) || o.Validate() != nil {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, sid, "")
	if err != nil {
		return err
	}
	if err := p.checkInstalledCanvasAgent(ctx, tx, s); err != nil {
		return err
	}
	return fn(tx, s)
}

func (p *Postgres) checkInstalledCanvasAgent(ctx context.Context, tx *sql.Tx, s harness.Session) error {
	const installed = `SELECT EXISTS(SELECT 1 FROM dots d JOIN users viewer ON viewer.id=d.user_id
 JOIN user_agent_bindings b ON b.user_id=viewer.id AND b.enabled
 JOIN agent_definitions def ON def.id=b.agent_id AND def.status='ACTIVE'
 LEFT JOIN users creator ON creator.id=def.owner_user_id
 WHERE d.id=@ AND b.agent_id=? AND (def.visibility='SYSTEM' OR def.owner_user_id=viewer.id
 OR (def.visibility='PUBLIC' AND creator.tenant_id=viewer.tenant_id)))`
	var authorized bool
	if err := tx.QueryRowContext(ctx, bindTimelineQuery(installed), s.DotID, s.AgentID).Scan(&authorized); err != nil {
		return pgError(err)
	}
	if !authorized {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}

func (p *Postgres) ReadCanvas(ctx context.Context, o api.Scope, sid, id string, rev int) (wire.Document, error) {
	var doc wire.Document
	if rev < 0 {
		return doc, api.ErrInvalid
	}
	err := p.readCanvasScope(ctx, o, sid, id, func(tx *sql.Tx, s harness.Session) error {
		var err error
		doc, err = p.canvasDoc(ctx, tx, s, id, rev)
		return err
	})
	return doc, err
}

func (p *Postgres) CanvasHistory(ctx context.Context, o api.Scope, sid, id string, before, limit int) ([]wire.Revision, error) {
	if before < 0 || contracts.ValidPage(limit) != nil {
		return nil, api.ErrInvalid
	}
	out := make([]wire.Revision, 0)
	err := p.readCanvasScope(ctx, o, sid, id, func(tx *sql.Tx, s harness.Session) error {
		q, args := p.canvasView(s, id)
		if before > 0 {
			var exists bool
			if err := tx.QueryRowContext(ctx, bindTimelineQuery("SELECT EXISTS(SELECT 1"+q+")"), args...).Scan(&exists); err != nil {
				return pgError(err)
			}
			if !exists {
				return contracts.ErrNotFound
			}
			q += " AND r.revision<?"
			args = append(args, before)
		}
		q = "SELECT r.revision,r.author_type,r.author_id,r.patch_summary,r.hunks_json,r.created_at" + q + " ORDER BY r.revision DESC LIMIT ?"
		args = append(args, limit)
		rows, err := tx.QueryContext(ctx, bindTimelineQuery(q), args...)
		if err != nil {
			return pgError(err)
		}
		defer rows.Close()
		size := 0
		for rows.Next() {
			var r wire.Revision
			var raw []byte
			if err := rows.Scan(&r.Revision, &r.AuthorType, &r.AuthorID, &r.PatchSummary, &raw, &r.CreatedAt); err != nil {
				return err
			}
			if err := json.Unmarshal(raw, &r.Hunks); err != nil {
				return err
			}
			if !contracts.IncludeCanvasRevision(&size, r) {
				break
			}
			out = append(out, r)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if before == 0 && len(out) == 0 {
			return contracts.ErrNotFound
		}
		return nil
	})
	return out, err
}

func (p *Postgres) CanvasRevisionVisible(ctx context.Context, o api.Scope, sid, id string, rev int) (bool, error) {
	if rev < 1 {
		return false, api.ErrInvalid
	}
	var exists bool
	err := p.readCanvasScope(ctx, o, sid, id, func(tx *sql.Tx, s harness.Session) error {
		q, args := p.canvasView(s, id)
		return tx.QueryRowContext(ctx, bindTimelineQuery("SELECT EXISTS(SELECT 1"+q+" AND r.revision=?)"), append(args, rev)...).Scan(&exists)
	})
	return exists, err
}

func (p *Postgres) canvasMarker(ctx context.Context, tx *sql.Tx, s harness.Session, ev harness.SessionEvent) (uint64, error) {
	saved, err := pgAppendInTx(ctx, tx, s, ev, s.LastSeq)
	return saved.Seq, err
}

func (p *Postgres) WriteCanvas(ctx context.Context, o api.Scope, sid string, a wire.Actor, e wire.Edit) (wire.Document, error) {
	var no wire.Document
	if !contracts.ValidID(sid) || o.Validate() != nil {
		return no, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return no, err
	}
	defer tx.Rollback()
	var lease contracts.Run
	// Acquire run before session, in the same order as durable step commits.
	if a.Type == wire.Agent {
		view, err := pgSession(ctx, tx, o, sid, "")
		if err != nil {
			return no, err
		}
		lease, err = pgLockLease(ctx, tx, contracts.CanvasClaim(view, a))
		if err != nil {
			return no, err
		}
	}
	s, err := pgSession(ctx, tx, o, sid, " FOR UPDATE")
	if err != nil {
		return no, err
	}
	if err = p.currentAgent(ctx, tx, s); err != nil {
		return no, err
	}
	// Re-read the active ceiling and the effective pin after currentAgent has
	// locked the binding and definition. A concurrent rollback may have won
	// between the initial session read and those locks.
	var current, pinned []byte
	err = tx.QueryRowContext(ctx, bindTimelineQuery(`SELECT COALESCE(pin.version,active.version),active.tool_policy,COALESCE(pin.tool_policy,active.tool_policy)
		FROM sessions s JOIN agent_versions active ON active.agent_id=s.agent_id AND active.lifecycle_state='ACTIVE'`+sessionPinJoin+`WHERE s.id=@ AND s.agent_id=?`), sid, s.AgentID).Scan(&s.AgentVersion, &current, &pinned)
	if err != nil {
		return no, pgError(err)
	}
	if err = contracts.CheckCanvasEdit(ctx, s, a, e); err != nil {
		return no, err
	}
	if a.Type == wire.Agent {
		for _, raw := range [][]byte{current, pinned} {
			var policy registry.ToolPolicy
			if err = json.Unmarshal(raw, &policy); err != nil {
				return no, err
			}
			if !contracts.CanvasGranted(policy, e.Action) {
				return no, api.ErrForbidden
			}
		}
	}
	if err = timelineWriteAllowed(ctx, tx, sid); err != nil {
		return no, err
	}
	fp := contracts.CanvasFingerprint(a, e)
	var oldHash string
	var oldRev int
	err = tx.QueryRowContext(ctx, "SELECT request_hash,revision FROM canvas_revisions WHERE session_id=$1 AND operation_id=$2", sid, e.OperationID).Scan(&oldHash, &oldRev)
	if err == nil {
		if oldHash != fp {
			return no, api.ErrConflict
		}
		doc, err := p.canvasDoc(ctx, tx, s, e.CanvasID, oldRev)
		if errors.Is(err, contracts.ErrNotFound) {
			err = api.ErrConflict
		}
		return doc, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return no, pgError(err)
	}
	var high int
	err = tx.QueryRowContext(ctx, "SELECT current_revision FROM canvas_documents WHERE id=$1 AND dot_id=$2 AND agent_id=$3 FOR UPDATE", e.CanvasID, s.DotID, s.AgentID).Scan(&high)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return no, pgError(err)
	}
	var cur, base wire.Document
	if high != 0 && e.Action != "create" {
		cur, err = p.canvasDoc(ctx, tx, s, e.CanvasID, 0)
		if err != nil {
			return no, err
		}
		base = cur
		if e.Action == "patch" && cur.CurrentRevision != e.BaseRevision {
			base, err = p.canvasDoc(ctx, tx, s, e.CanvasID, e.BaseRevision)
			if err != nil && !errors.Is(err, contracts.ErrNotFound) {
				return no, err
			}
		}
	}
	doc, rev, err := contracts.CanvasMutation(s, a, e, cur, base, high, time.Now().UTC().Truncate(time.Microsecond))
	if err != nil {
		return no, err
	}
	ev, stream := contracts.CanvasEffect(s, doc, e.Action)
	seq, err := p.canvasMarker(ctx, tx, s, ev)
	if err != nil {
		return no, err
	}
	if high == 0 {
		_, err = tx.ExecContext(ctx, "INSERT INTO canvas_documents(id,user_id,dot_id,agent_id,session_id,title,kind,language,content,current_revision,updated_by,created_at,updated_at) SELECT $1,user_id,id,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11 FROM dots WHERE id=$12", doc.ID, s.AgentID, s.ID, doc.Title, doc.Kind, doc.Language, doc.Content, doc.CurrentRevision, doc.UpdatedBy, doc.CreatedAt, doc.UpdatedAt, s.DotID)
	} else {
		_, err = tx.ExecContext(ctx, "UPDATE canvas_documents SET current_revision=$1,content=$2,updated_by=$3,updated_at=$4 WHERE id=$5", doc.CurrentRevision, doc.Content, doc.UpdatedBy, doc.UpdatedAt, doc.ID)
	}
	if err != nil {
		return no, pgError(err)
	}
	hunks, _ := json.Marshal(rev.Hunks)
	_, err = tx.ExecContext(ctx, "INSERT INTO canvas_revisions(canvas_id,revision,dot_id,session_id,seq_no,operation_id,request_hash,author_type,author_id,patch_summary,hunks_json,content_snapshot,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)", doc.ID, rev.Revision, s.DotID, s.ID, seq, e.OperationID, fp, a.Type, a.ID, rev.PatchSummary, string(hunks), doc.Content, doc.UpdatedAt)
	if err != nil {
		return no, pgError(err)
	}
	if err = pgRunEvent(ctx, tx, contracts.Run{ID: a.RunID, SessionID: sid}, stream); err != nil {
		return no, err
	}
	if a.Type == wire.Agent {
		if err = pgCheckExpiry(ctx, tx, lease.LeaseExpiresAt); err != nil {
			return no, err
		}
	}
	if err = tx.Commit(); err != nil {
		return no, pgError(err)
	}
	return doc, nil
}
