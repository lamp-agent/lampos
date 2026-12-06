package store

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func liveAccounting(owner api.Scope) bool {
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && c.Class == traffic.Live
}

type runUsageReader interface {
	RunTraceNode(context.Context, api.Scope, string) (api.TraceNode, error)
	ClaimCostAnomaly(context.Context, api.Scope, string) (bool, error)
}

// RecordTraceUsage reads after commit, independently of cancellation, within a
// single bounded budget. Observation failures cannot change execution status.
func RecordTraceUsage(ctx context.Context, repo any, claim Run) {
	reader, ok := repo.(runUsageReader)
	if !ok || !liveAccounting(claim.Owner) {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	node, err := reader.RunTraceNode(ctx, claim.Owner, claim.ID)
	if err != nil {
		return
	}
	telemetry.RecordTraceUsage(ctx, node)
	if !terminalRun(RunStatus(node.Status)) {
		return
	}
	// A late child can settle after a quorum or timeout released its parent.
	for depth := 0; node.ParentRunID != ""; depth++ {
		if depth >= maxTraceNodes {
			return
		}
		node, err = reader.RunTraceNode(ctx, claim.Owner, node.ParentRunID)
		if err != nil {
			return
		}
	}
	limit := telemetry.CostAnomalyMultiplier()
	if !terminalRun(RunStatus(node.Status)) || node.SelfUsage.CostMicros <= 0 || node.SelfUsage.UnpricedCalls > 0 ||
		float64(node.SubtreeUsage.CostMicros) <= float64(node.SelfUsage.CostMicros)*limit {
		return
	}
	if won, err := reader.ClaimCostAnomaly(ctx, claim.Owner, node.RunID); err == nil && won {
		telemetry.WarnCostAnomaly(ctx, node, limit)
	}
}
