package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

// TaintStore commits provenance before a tool result can enter a model
// checkpoint or a Code Mode receipt. A crash between those writes can leave
// extra restrictions, but never a replayable result without its restrictions.
type TaintStore interface {
	SaveTaint(context.Context, Run, ifc.State) error
}

type parentTaintKey struct{}

// WithParentTaint carries restrictions from a live, non-durable handoff.
// A durable handoff also reads the latest parent state under its lease lock.
func WithParentTaint(ctx context.Context, state ifc.State) context.Context {
	if !state.IsTainted {
		return ctx
	}
	return context.WithValue(ctx, parentTaintKey{}, slices.Clone(state.TaintSources))
}

func (r *Run) inheritTaint(ctx context.Context, parent ifc.State) {
	// Never inherit a parent's boundary, Agent grants or URL exceptions.
	for _, source := range parent.TaintSources {
		r.TaintState.Taint(0, source)
	}
	if sources, ok := ctx.Value(parentTaintKey{}).([]string); ok {
		if len(sources) == 0 {
			r.TaintState.Taint(0, "handoff")
		}
		for _, source := range sources {
			r.TaintState.Taint(0, source)
		}
	}
}

func (m *Memory) SaveTaint(ctx context.Context, claim Run, update ifc.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	r := m.runs[claim.ID]
	state, err := r.TaintState.Merge(update)
	if err != nil {
		return err
	}
	if !time.Now().Before(r.LeaseExpiresAt) {
		return ErrStaleLeaseFence
	}
	r.TaintState = state
	m.runs[r.ID] = r
	return nil
}

func (r *Run) decodeTaint(raw []byte) error {
	var state ifc.State
	if json.Unmarshal(raw, &state) != nil || state.Validate() != nil {
		return api.ErrInvalid
	}
	r.TaintState = state
	return nil
}

// loadLockedTaint is called after pgLockLease. Keep the potentially large
// sets of domains and hashes off the hot heartbeat and token-delta paths.
func (r *Run) loadLockedTaint(ctx context.Context, tx *sql.Tx) error {
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT taint_state FROM agent_runs WHERE id=$1", r.ID).Scan(&raw); err != nil {
		return pgError(err)
	}
	return r.decodeTaint(raw)
}

func (p *Postgres) SaveTaint(ctx context.Context, claim Run, update ifc.State) error {
	return p.withStepLease(ctx, claim, func(tx *sql.Tx, locked Run) error {
		if err := locked.loadLockedTaint(ctx, tx); err != nil {
			return err
		}
		merged, err := locked.TaintState.Merge(update)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE agent_runs SET taint_state=$2 WHERE id=$1", locked.ID, string(raw))
		return pgError(err)
	})
}
