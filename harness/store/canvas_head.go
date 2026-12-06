package store

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

// AdvancedCanvasHead returns the new writable head only when immutable canvas
// receipts account for every intervening event. A model result can then be
// committed without repeating inference or overwriting a conversational turn.
func AdvancedCanvasHead(ctx context.Context, repo harness.SessionStore, before harness.Session) (harness.Session, error) {
	if c, ok := repo.(*Cached); ok {
		repo = c.Repository
	}
	if r, ok := repo.(interface {
		advancedCanvasHead(context.Context, harness.Session) (harness.Session, error)
	}); ok {
		return r.advancedCanvasHead(ctx, before)
	}
	return harness.Session{}, api.ErrConflict
}

func canAdvanceCanvas(before, after harness.Session) bool {
	if before.ID != after.ID || before.Owner != after.Owner || before.DotID != after.DotID ||
		before.AgentID != after.AgentID || before.AgentVersion != after.AgentVersion || after.LastSeq <= before.LastSeq ||
		after.ActiveHead() != after.LastSeq {
		return false
	}
	if after.LineageRevision == before.LineageRevision {
		return before.ActiveHead() == before.LastSeq
	}
	// Appending the first canvas marker to a rewound session seals the old
	// suffix once. The caller also verifies the old physical tip is hidden.
	return before.ActiveHead() < before.LastSeq && after.LineageRevision == before.LineageRevision+1
}

func (m *Memory) advancedCanvasHead(ctx context.Context, before harness.Session) (harness.Session, error) {
	var current harness.Session
	err := m.AgentRegistry().WithInstalledAgents(ctx, before.Owner, []string{before.AgentID}, func(installed map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		h, err := m.find(before.Owner, before.ID)
		if err != nil {
			return err
		}
		current = copySession(h.session)
		current.AgentVersion = installed[before.AgentID].Version.Version
		if !canAdvanceCanvas(before, current) ||
			before.LineageRevision != current.LineageRevision && h.includes(current.LastSeq, before.LastSeq) {
			return api.ErrConflict
		}
		start, _ := slices.BinarySearchFunc(h.canvasMarkers, before.LastSeq+1, compareCanvasSeq)
		if uint64(len(h.canvasMarkers)-start) != current.LastSeq-before.LastSeq {
			return api.ErrConflict
		}
		return nil
	})
	return current, err
}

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
	if !canAdvanceCanvas(before, current) {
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
