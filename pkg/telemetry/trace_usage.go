package telemetry

import (
	"context"
	"log/slog"

	"github.com/lamp-agent/lampos/api"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// RecordTraceUsage stamps committed totals. They are snapshots, never deltas
// to add to the provider metrics or to another invocation of the same run.
func RecordTraceUsage(ctx context.Context, n api.TraceNode) {
	if privateTelemetry(ctx) {
		return
	}
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	stamp := func(prefix string, u api.RunUsage) {
		span.SetAttributes(
			attribute.Int64(prefix+"input_tokens", u.InputTokens), attribute.Int64(prefix+"cached_tokens", u.CachedTokens),
			attribute.Int64(prefix+"output_tokens", u.OutputTokens), attribute.Int64(prefix+"tool_calls", u.ToolCalls),
			attribute.Int64(prefix+"child_runs", u.ChildRuns), attribute.Int64(prefix+"cost_micros", u.CostMicros),
			attribute.Int64(prefix+"verifier_calls", u.VerifierCalls), attribute.Int64(prefix+"unpriced_calls", u.UnpricedCalls))
	}
	stamp("lamp.self.", n.SelfUsage)
	stamp("lamp.subtree.", n.SubtreeUsage)
	span.SetAttributes(attribute.String("lamp.delegation_kind", n.DelegationKind),
		attribute.Int64("lamp.allocated_token_budget", n.AllocatedTokenBudget),
		attribute.Int64("lamp.actual_tokens_used", n.SelfUsage.InputTokens+n.SelfUsage.OutputTokens),
		attribute.Int64("lamp.offloaded_artifact_bytes", n.OffloadedArtifactBytes),
		attribute.Int64("lamp.returned_summary_chars", n.ReturnedSummaryChars),
		attribute.Int("lamp.bot_hop_count", n.BotHopCount))
	if n.ParentRunID != "" {
		span.SetAttributes(attribute.String("lamp.parent_run_id", n.ParentRunID), attribute.String("lamp.child_run_id", n.RunID))
	}
}

func WarnCostAnomaly(ctx context.Context, root api.TraceNode, multiplier float64) {
	if privateTelemetry(ctx) {
		return
	}
	ctx = WithCorrelation(ctx, Correlation{RunID: root.RunID, AgentID: root.AgentID, AgentVersion: root.AgentVersion, SessionID: root.SessionID})
	RecordMultiAgentCostAnomaly(ctx, root.AgentID)
	slog.WarnContext(ctx, "multi-agent cost threshold exceeded", "self_cost_micros", root.SelfUsage.CostMicros, "subtree_cost_micros", root.SubtreeUsage.CostMicros, "multiplier", multiplier)
}
