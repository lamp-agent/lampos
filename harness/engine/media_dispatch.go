package engine

import (
	"context"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools/media"
)

// Reading a large reference may outlive a lease or an Agent publication.
// Recheck the billable dispatch at the adapter boundary after preparing input.
func (h *DynamicHarness) mediaDispatchContext(ctx context.Context, s harness.Session, p HarnessProfile) context.Context {
	return media.WithPollFence(ctx, func() error {
		if err := h.checkAgentRevision(ctx, s, p); err != nil {
			return err
		}
		if permit, ok := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization); ok {
			return h.cfg.Durable.CheckRunLease(ctx, permit.run)
		}
		return ctx.Err()
	})
}
