package cluster

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
)

func (h *Hands) PurgeWorkspace(ctx context.Context, owner api.Scope, sessionID string) error {
	if !wire.ValidSessionID(sessionID) {
		return api.ErrInvalid
	}
	if h.Manager == nil || h.Nodes == nil {
		return hands.ErrUnavailable
	}
	r, err := h.Manager.Get(ctx, owner)
	if errors.Is(err, lifecycle.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if r.PendingReset != "" {
		return api.ErrConflict
	}
	if r.Tier == lifecycle.Cold && r.Snapshot == nil && r.Phase == "" {
		return nil
	}
	// Guest admission fences this session's jobs and persists its tombstone.
	// Other sessions can continue using the same active generation.
	return h.visit(ctx, owner, func(ctx context.Context, _ drivers.Spec, c *guestd.Client) error {
		return c.PurgeSession(ctx, sessionID)
	})
}

func (h *Hands) ResetComputer(ctx context.Context, owner api.Scope, operationID string) error {
	if h.Manager == nil {
		return hands.ErrUnavailable
	}
	return placementErr(h.Manager.Reset(ctx, owner, operationID))
}

// RetireOwnerWorkers also covers assigned workers orphaned by a controller
// crash before the operation's completion callback could run.
func (h *Hands) RetireOwnerWorkers(ctx context.Context, o api.Scope) error {
	if h.Pool == nil {
		return nil
	}
	pool, ok := h.Pool.(interface {
		RetireOwner(context.Context, api.Scope) error
	})
	if !ok {
		return hands.ErrUnavailable
	}
	return pool.RetireOwner(ctx, o)
}
