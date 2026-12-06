package telemetry

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api/browserflow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// WorkflowMeasurement compares an approved workflow's source episode with
// its replay. SourceTokens includes only model planning that the zero-vision
// path skips. Never include unrelated run usage, cached tokens twice, or
// estimates supplied by a script. A zero field denotes missing evidence.
type WorkflowMeasurement struct {
	SourceTokens                   int64
	SourceDuration, ReplayDuration time.Duration
}

// RecordCrystallizedWorkflow counts a verified outcome once. A drift handoff
// may still consume model tokens and time, so it cannot claim savings.
func RecordCrystallizedWorkflow(ctx context.Context, outcome string, sample WorkflowMeasurement) {
	m := currentMetrics(ctx)
	if m == nil || (outcome != browserflow.FastSuccess && outcome != browserflow.DOMDriftFallback) {
		return
	}
	m.workflowRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
	if outcome != browserflow.FastSuccess {
		return
	}
	if sample.SourceTokens > 0 {
		m.workflowTokens.Add(ctx, sample.SourceTokens)
	}
	if sample.SourceDuration > 0 && sample.ReplayDuration > 0 {
		saved := max(sample.SourceDuration-sample.ReplayDuration, 0)
		m.workflowLatency.Record(ctx, float64(saved)/float64(time.Millisecond))
	}
}
