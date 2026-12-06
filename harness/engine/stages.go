package engine

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Recall is the shared history hydration boundary across direct, durable and live turns.
func (h *DynamicHarness) recallWindow(ctx context.Context, owner api.Scope, sessionID, agentID string) (harness.Window, error) {
	defer telemetry.TimeStage(ctx, agentID, telemetry.StageContext)()
	return h.cfg.Store.Recall(ctx, owner, sessionID)
}
