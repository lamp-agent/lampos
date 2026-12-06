package telemetry

import (
	"context"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// A scope belongs to one local invocation. A trace may contain many unrelated
// runs, so neither the TraceID nor a caller-supplied header identifies a scope.
// Carry copies the span, preserving the scope even after its parent has ended.
type ifcScope struct {
	mu      sync.Mutex
	tainted bool
	active  map[*scopedSpan]struct{}
}

type scopedSpan struct {
	trace.Span
	scope       *ifcScope
	correlation Correlation // protected by scope.mu
}

var taintedAttribute = attribute.Bool("lamp.security.tainted", true)

func (p *Provider) startSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if privateTelemetry(ctx) {
		return detachTrace(ctx), disabledSpan
	}
	parent, _ := trace.SpanFromContext(ctx).(*scopedSpan)
	correlation := CorrelationFrom(ctx)
	ctx, span := p.tracer.Start(ctx, name, opts...)
	if !span.IsRecording() {
		return ctx, span
	}
	var scope *ifcScope
	if parent == nil || name == "invoke_agent" || parent.TracerProvider() != p.traces {
		scope = &ifcScope{active: make(map[*scopedSpan]struct{})}
	} else {
		scope = parent.scope
	}
	s := &scopedSpan{Span: span, scope: scope, correlation: correlation}
	scope.mu.Lock()
	if scope.tainted {
		s.SetAttributes(taintedAttribute)
	} else {
		scope.active[s] = struct{}{}
	}
	scope.mu.Unlock()
	return trace.ContextWithSpan(ctx, s), s
}

func (s *scopedSpan) End(opts ...trace.SpanEndOption) {
	s.scope.mu.Lock()
	delete(s.scope.active, s)
	s.scope.mu.Unlock()
	s.Span.End(opts...)
}

// MarkTainted annotates all active spans of this invocation, including
// concurrent tools, and any spans subsequently started from their contexts.
// The durable run state remains the sole source of policy decisions.
func MarkTainted(ctx context.Context) {
	if !Enabled() || privateTelemetry(ctx) {
		return
	}
	span := trace.SpanFromContext(ctx)
	s, ok := span.(*scopedSpan)
	if !ok {
		span.SetAttributes(taintedAttribute)
		return
	}
	scope := s.scope
	scope.mu.Lock()
	if !scope.tainted {
		scope.tainted = true
		for live := range scope.active {
			live.SetAttributes(taintedAttribute)
		}
		scope.active = nil
	}
	scope.mu.Unlock()
}

func ifcReason(reason string) string {
	if api.IsIFCReason(reason) {
		return reason
	}
	return "unknown"
}

func RecordIFCBlock(ctx context.Context, reason string) {
	reason = ifcReason(reason)
	audit(ctx, auditEvent{Event: "ifc_block", Reason: reason})
	if m := currentMetrics(ctx); m != nil {
		m.ifcBlocks.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
		trace.SpanFromContext(ctx).AddEvent("lamp.security.ifc.block", trace.WithAttributes(attribute.String("lamp.security.reason", reason)))
	}
}

// RecordIFCAudit reports an observation without changing the block counter.
func RecordIFCAudit(ctx context.Context, reason string) {
	if Enabled() && !privateTelemetry(ctx) {
		trace.SpanFromContext(ctx).AddEvent("lamp.security.ifc.audit", trace.WithAttributes(attribute.String("lamp.security.reason", ifcReason(reason))))
	}
}
