package contracts

import (
	"context"
	"encoding/json"
	"slices"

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

func (r *Run) InheritTaint(ctx context.Context, parent ifc.State) {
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

func (r *Run) DecodeTaint(raw []byte) error {
	var state ifc.State
	if json.Unmarshal(raw, &state) != nil || state.Validate() != nil {
		return api.ErrInvalid
	}
	r.TaintState = state
	return nil
}
