package artifacts

import (
	"context"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

// Keep the observation local to a single dispatched operation. A matching
// pre-existing URI alone cannot prove that this invocation registered it.
type toolWriteKey struct{}
type toolWrites struct {
	repo               *Repository
	owner              api.Scope
	session, operation string
	mu                 sync.Mutex
	registered         map[string]bool
}

// TrackToolWrites observes the first 16 distinct registrations for the current
// operation. Nested dispatches and writes through another repository are excluded.
func (r *Repository) TrackToolWrites(ctx context.Context, owner api.Scope, session string) context.Context {
	operation := api.ToolIdempotencyKeyFromContext(ctx)
	if operation == "" || r == nil {
		return ctx
	}
	return context.WithValue(ctx, toolWriteKey{}, &toolWrites{repo: r, owner: owner, session: session, operation: operation})
}

func (r *Repository) toolWrites(ctx context.Context, owner api.Scope, session string) *toolWrites {
	w, _ := ctx.Value(toolWriteKey{}).(*toolWrites)
	if w == nil || w.repo != r || w.owner != owner || w.session != session || w.operation != api.ToolIdempotencyKeyFromContext(ctx) {
		return nil
	}
	return w
}

func (r *Repository) noteToolWrite(ctx context.Context, owner api.Scope, session, id string) {
	if w := r.toolWrites(ctx, owner, session); w != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.registered == nil {
			w.registered = map[string]bool{}
		}
		if len(w.registered) < 16 {
			w.registered[id] = true
		}
	}
}

// ToolWrote checks successful publication only. It grants no read authority.
func (r *Repository) ToolWrote(ctx context.Context, owner api.Scope, session, id string) bool {
	w := r.toolWrites(ctx, owner, session)
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.registered[id]
}
