package store

import (
	"context"
	"database/sql"

	"github.com/lamp-agent/lampos/api"
)

// TimelinePointReader validates a conversation target against the retained
// lineage. A redo can select a retained future event until a new append diverges.
type TimelinePointReader interface {
	CheckTimelinePoint(context.Context, api.Scope, string, uint64, bool) error
}

func (m *Memory) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.Validate() != nil || !validID(id) {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(o, id)
	if err != nil {
		return err
	}
	if !timelineEligible(h.session) {
		return api.ErrForbidden
	}
	through := h.session.ActiveHead()
	if redo {
		through = h.session.LastSeq
	}
	if !h.includes(through, seq) {
		return api.ErrInvalid
	}
	return nil
}

func (p *Postgres) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	if o.Validate() != nil || !validID(id) {
		return api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, "")
	if err != nil {
		return err
	}
	if !timelineEligible(s) {
		return api.ErrForbidden
	}
	return pgTimelinePoint(ctx, tx, s, seq, redo)
}

func (c *Cached) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	reader, ok := c.Repository.(TimelinePointReader)
	if !ok {
		return api.ErrForbidden
	}
	return reader.CheckTimelinePoint(ctx, o, id, seq, redo)
}
