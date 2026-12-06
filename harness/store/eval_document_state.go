package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
)

// HarvestDocumentState is the visible document state immediately before a
// particular conversation event. Exporters must redact its contents.
type HarvestDocumentState struct {
	Canvases []canvas.Document
	Plan     *plan.Ledger
}

const maxHarvestCanvases = 16

type evalDocumentReader interface {
	EvalDocumentStateAt(context.Context, api.Scope, string, uint64, uint64) (HarvestDocumentState, error)
}

type planAnchor struct {
	seq      uint64
	run      string
	revision int
}

func (c *Cached) EvalDocumentStateAt(ctx context.Context, owner api.Scope, sid string, before, lineage uint64) (HarvestDocumentState, error) {
	r, ok := c.Repository.(evalDocumentReader)
	if !ok {
		return HarvestDocumentState{}, api.ErrForbidden
	}
	return r.EvalDocumentStateAt(ctx, owner, sid, before, lineage)
}

func (m *Memory) EvalDocumentStateAt(ctx context.Context, owner api.Scope, sid string, before, lineage uint64) (HarvestDocumentState, error) {
	var state HarvestDocumentState
	if owner.Validate() != nil || !validID(sid) || before == 0 {
		return state, api.ErrInvalid
	}
	m.mu.RLock()
	h := m.sessions[sid]
	if h == nil || h.session.Owner != owner {
		m.mu.RUnlock()
		return state, ErrNotFound
	}
	agent := h.session.AgentID
	m.mu.RUnlock()
	err := m.AgentRegistry().WithInstalledAgents(ctx, owner, []string{agent}, func(_ map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		h := m.sessions[sid]
		if h == nil || h.session.Owner != owner || h.session.AgentID != agent {
			return ErrNotFound
		}
		if err := checkSessionParticipant(ctx, h.session, m.sessionParticipantLocked); err != nil {
			return err
		}
		if h.session.LineageRevision != lineage || !h.includes(h.session.ActiveHead(), before) {
			return api.ErrConflict
		}
		// Each segment points to an immutable range of one authorized physical
		// session. The latest visible marker for an ID supplies its exact text.
		docs := make(map[string]canvas.Document)
		var err error
		h.visitSegments(before-1, func(seg historySegment) bool {
			rows := seg.source.canvasMarkers
			first, _ := slices.BinarySearchFunc(rows, seg.first, compareCanvasSeq)
			for _, row := range rows[first:] {
				if row.seq > seg.last {
					break
				}
				doc := row.doc
				doc.SessionID = sid
				docs[doc.ID] = doc
				if len(docs) > maxHarvestCanvases {
					err = fmt.Errorf("%w: too many canvases to export", api.ErrInvalid)
					return false
				}
			}
			anchors := seg.source.planAnchors
			for i := len(anchors) - 1; i >= 0; i-- {
				a := anchors[i]
				if a.seq < seg.first || a.seq > seg.last {
					continue
				}
				latest := copyPlan(&m.plans[a.run][a.revision-1])
				state.Plan = &latest
				break
			}
			return true
		})
		for _, doc := range docs {
			state.Canvases = append(state.Canvases, doc)
		}
		slices.SortFunc(state.Canvases, func(a, b canvas.Document) int { return strings.Compare(a.ID, b.ID) })
		return err
	})
	if err != nil {
		return HarvestDocumentState{}, err
	}
	if !state.Plan.Open() {
		state.Plan = nil
	}
	return state, nil
}

func (p *Postgres) EvalDocumentStateAt(ctx context.Context, o api.Scope, sid string, before, lineage uint64) (HarvestDocumentState, error) {
	var state HarvestDocumentState
	if o.Validate() != nil || !validID(sid) || before == 0 {
		return state, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return state, err
	}
	defer tx.Rollback()
	// The eval export also accepts an owner's archived task.
	s, err := scanSession(tx.QueryRowContext(ctx, pgOwnedSessions+" AND s.id=$3", tenantDigest(o.TenantID), o.UserID, sid), o)
	if err != nil {
		return state, pgError(err)
	}
	if err := checkSessionParticipant(ctx, s, func(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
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
	rows, err := tx.QueryContext(ctx, bindTimelineQuery(q), append(args, maxHarvestCanvases+1)...)
	if err != nil {
		return state, pgError(err)
	}
	defer rows.Close()
	for rows.Next() {
		if len(state.Canvases) == maxHarvestCanvases {
			return HarvestDocumentState{}, fmt.Errorf("%w: too many canvases to export", api.ErrInvalid)
		}
		doc := canvas.Document{SessionID: sid, AgentID: s.AgentID}
		if err := rows.Scan(&doc.ID, &doc.Title, &doc.Kind, &doc.Language, &doc.CreatedAt, &doc.CurrentRevision, &doc.UpdatedBy, &doc.UpdatedAt, &doc.Content); err != nil {
			return HarvestDocumentState{}, pgError(err)
		}
		state.Canvases = append(state.Canvases, doc)
	}
	if err := rows.Err(); err != nil {
		return HarvestDocumentState{}, pgError(err)
	}
	var data []byte
	err = tx.QueryRowContext(ctx, pgLineageSpans+` SELECT j.data FROM spans
 JOIN run_stream_events j ON j.session_id=spans.src
 WHERE j.event_type='agent.plan.updated' AND j.data->>'run_id'=j.run_id::text AND j.data->>'session_id'=spans.src::text
 AND (j.data->>'canonical_seq')::bigint BETWEEN spans.lo AND LEAST(spans.hi,$2)
 ORDER BY (j.data->>'canonical_seq')::bigint DESC,j.seq_no DESC LIMIT 1`, sid, boundary).Scan(&data)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return HarvestDocumentState{}, pgError(err)
	}
	if len(data) > 0 {
		var ledger plan.Ledger
		if err := json.Unmarshal(data, &ledger); err != nil || ledger.Validate() != nil {
			return HarvestDocumentState{}, api.ErrConflict
		}
		if ledger.Open() {
			state.Plan = &ledger
		}
	}
	return state, nil
}
