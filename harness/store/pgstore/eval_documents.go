package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) EvalDocumentStateAt(ctx context.Context, o api.Scope, sid string, before, lineage uint64) (contracts.HarvestDocumentState, error) {
	var state contracts.HarvestDocumentState
	if o.Validate() != nil || !contracts.ValidID(sid) || before == 0 {
		return state, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return state, err
	}
	defer tx.Rollback()
	// The eval export also accepts an owner's archived task.
	s, err := scanSession(tx.QueryRowContext(ctx, pgOwnedSessions+" AND s.id=$3", contracts.TenantDigest(o.TenantID), o.UserID, sid), o)
	if err != nil {
		return state, pgError(err)
	}
	if err := contracts.CheckSessionParticipant(ctx, s, func(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
		return pgSessionParticipant(ctx, tx, room, actor)
	}); err != nil {
		return state, err
	}
	if err := p.checkInstalledCanvasAgent(ctx, tx, s); err != nil {
		return state, err
	}
	if s.LineageRevision != lineage {
		return state, api.ErrConflict
	}
	if err := pgTimelinePoint(ctx, tx, s, before, false); err != nil {
		return state, err
	}
	boundary := before - 1
	s.ActiveHeadSeqNo = &boundary
	view, args := p.canvasView(s, "")
	// Rank the IDs and revisions before reading any content blobs.
	q := `WITH selected AS (SELECT c.id AS id,MAX(r.revision) AS revision` + view + `
 GROUP BY c.id ORDER BY c.id LIMIT ?)
 SELECT c.id::text,c.title,c.kind,c.language,c.created_at,r.revision,r.author_type,r.created_at,r.content_snapshot
 FROM selected v JOIN canvas_documents c ON c.id=v.id
 JOIN canvas_revisions r ON r.canvas_id=v.id AND r.revision=v.revision ORDER BY c.id`
	rows, err := tx.QueryContext(ctx, bindTimelineQuery(q), append(args, contracts.MaxHarvestCanvases+1)...)
	if err != nil {
		return state, pgError(err)
	}
	defer rows.Close()
	for rows.Next() {
		if len(state.Canvases) == contracts.MaxHarvestCanvases {
			return contracts.HarvestDocumentState{}, fmt.Errorf("%w: too many canvases to export", api.ErrInvalid)
		}
		doc := canvas.Document{SessionID: sid, AgentID: s.AgentID}
		if err := rows.Scan(&doc.ID, &doc.Title, &doc.Kind, &doc.Language, &doc.CreatedAt, &doc.CurrentRevision, &doc.UpdatedBy, &doc.UpdatedAt, &doc.Content); err != nil {
			return contracts.HarvestDocumentState{}, pgError(err)
		}
		state.Canvases = append(state.Canvases, doc)
	}
	if err := rows.Err(); err != nil {
		return contracts.HarvestDocumentState{}, pgError(err)
	}
	var data []byte
	err = tx.QueryRowContext(ctx, pgLineageSpans+` SELECT j.data FROM spans
 JOIN run_stream_events j ON j.session_id=spans.src
 WHERE j.event_type='agent.plan.updated' AND j.data->>'run_id'=j.run_id::text AND j.data->>'session_id'=spans.src::text
 AND (j.data->>'canonical_seq')::bigint BETWEEN spans.lo AND LEAST(spans.hi,$2)
 ORDER BY (j.data->>'canonical_seq')::bigint DESC,j.seq_no DESC LIMIT 1`, sid, boundary).Scan(&data)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return contracts.HarvestDocumentState{}, pgError(err)
	}
	if len(data) > 0 {
		var ledger plan.Ledger
		if err := json.Unmarshal(data, &ledger); err != nil || ledger.Validate() != nil {
			return contracts.HarvestDocumentState{}, api.ErrConflict
		}
		if ledger.Open() {
			state.Plan = &ledger
		}
	}
	return state, nil
}

func (p *Postgres) RunOverridesAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (json.RawMessage, error) {
	return p.evalTurnField(ctx, owner, sessionID, originSeq, "r.run_overrides")
}

func (p *Postgres) EvalPromptAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (string, error) {
	v, err := p.evalTurnField(ctx, owner, sessionID, originSeq, "r.checkpoint->>'eval_system_prompt'")
	return string(v), err
}

func (p *Postgres) evalTurnField(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64, field string) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if !contracts.ValidID(sessionID) {
		return nil, contracts.ErrNotFound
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
		FROM sessions s WHERE s.id=$3 AND s.dot_id=(`+pgOwnedDot+`)`, contracts.TenantDigest(owner.TenantID), owner.UserID, sessionID, strconv.FormatUint(originSeq, 10)).Scan(&raw)
	return json.RawMessage(raw), pgError(err)
}
