package durable

import (
	"context"
	"log/slog"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type invocationKey struct{}

type invocation struct {
	runID string
	epoch uint64
	span  trace.Span
}

// InvocationSpan returns the span that owns all checkpoints of this claim.
// A later worker gets its own invocation under the original enqueue span.
func InvocationSpan(ctx context.Context, run store.Run) trace.Span {
	v, ok := ctx.Value(invocationKey{}).(invocation)
	if !ok || v.runID != run.ID || v.epoch != run.LeaseEpoch {
		return nil
	}
	return v.span
}

// StartInvocation is shared with drivers which execute a claimed step directly.
// A nil span means this caller has no new recording or persistence work.
func StartInvocation(ctx context.Context, run store.Run) (context.Context, trace.Span) {
	// A claim can arrive from the queue without its original HTTP context.
	if _, bound := traffic.FromContext(ctx); !bound {
		if c, err := traffic.ForOwner(run.Owner.TenantID, run.Owner.UserID); err == nil && c.Class == traffic.DrillShadow {
			ctx, _ = traffic.WithContext(ctx, c)
		}
	}
	if InvocationSpan(ctx, run) != nil {
		return ctx, nil
	}
	ctx = telemetry.WithCorrelation(ctx, telemetry.Correlation{
		RunID: run.ID, SessionID: run.SessionID, UserID: run.Owner.UserID,
		AgentID: run.AgentID(), AgentName: run.AgentID(), AgentVersion: run.AgentVersion,
	})
	enabled := telemetry.Enabled()
	ctx = telemetry.Restore(ctx, run.TraceParent, run.TraceState)
	if !enabled {
		// A claim still owns terminal accounting when export is off. Relay
		// any remote context without creating a synthetic span.
		v := invocation{run.ID, run.LeaseEpoch, trace.SpanFromContext(ctx)}
		return context.WithValue(ctx, invocationKey{}, v), nil
	}
	ctx, span := telemetry.Start(ctx, "invoke_agent", telemetry.Operation("invoke_agent"),
		telemetry.Run(run.ID), telemetry.Session(run.SessionID), attribute.Int64("lamp.lease_epoch", int64(run.LeaseEpoch)))
	telemetry.NameAgentInvocation(span, run.AgentID())
	ctx = context.WithValue(ctx, invocationKey{}, invocation{run.ID, run.LeaseEpoch, span})
	return ctx, span
}

// RecordInvocation runs after heartbeat startup, before the child can release a
// parent barrier. Failure to record a trace never changes the run's outcome.
func RecordInvocation(ctx context.Context, run store.Run, db LeaseStore, logger *slog.Logger) {
	span := InvocationSpan(ctx, run)
	if traces, ok := db.(store.RunTraceStore); ok && span != nil && span.SpanContext().IsValid() {
		// Observability must not hold a worker indefinitely during a storage outage.
		write, cancel := context.WithTimeout(trace.ContextWithSpan(ctx, span), 500*time.Millisecond)
		defer cancel()
		if err := traces.RecordRunSpan(write, run); err != nil {
			logger.WarnContext(ctx, "run trace persistence unavailable", "run_id", run.ID)
		}
	}
}
