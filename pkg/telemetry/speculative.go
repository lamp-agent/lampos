package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func knownStage(stage string) bool {
	switch stage {
	case "window", "memory", "computer", "tool":
		return true
	default:
		return false
	}
}

// StartPrewarm deliberately excludes the draft, query and cache key.
func StartPrewarm(ctx context.Context, stage string) (context.Context, trace.Span) {
	if !Enabled() || !knownStage(stage) {
		return ctx, disabledSpan
	}
	return Start(ctx, "lamp.speculative.prewarm."+stage, attribute.String("lamp.speculative.stage", stage))
}

func RecordPrewarm(ctx context.Context, stage, outcome string) {
	m := currentMetrics(ctx)
	if m == nil || !knownStage(stage) {
		return
	}
	switch outcome {
	case "hit", "miss", "shed":
		m.prewarm.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage), attribute.String("outcome", outcome)))
	}
}

// RecordSpeculativeHit counts consumption by a formal call. A completed but
// abandoned prefetch does not save latency. Keep extension names out of labels.
func RecordSpeculativeHit(ctx context.Context, tool string, saved time.Duration) {
	m := currentMetrics(ctx)
	if m == nil || saved < 0 {
		return
	}
	switch tool {
	case "web_search", "web_fetch", "memory_search", "search_memory", "file_read", "read_artifact", "canvas_read":
	default:
		tool = "other"
	}
	m.toolHits.Add(ctx, 1, metric.WithAttributes(attribute.String("tool_name", tool)))
	m.savedLatency.Record(ctx, float64(saved)/float64(time.Millisecond))
}
