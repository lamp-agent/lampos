package telemetry

import (
	"context"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api/traffic"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var propagators = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

// Inject and Extract are for service-to-service calls. Baggage is untrusted
// metadata and must never participate in authorization or routing decisions.
func Inject(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	clearTraceHeaders(h)
	if privateTelemetry(ctx) {
		return
	}
	propagators.Inject(ctx, propagation.HeaderCarrier(h))
}

func clearTraceHeaders(h http.Header) {
	for name := range h {
		if strings.EqualFold(name, "traceparent") || strings.EqualFold(name, "tracestate") || strings.EqualFold(name, "baggage") {
			delete(h, name)
		}
	}
}

func Extract(ctx context.Context, h http.Header) context.Context {
	if privateTelemetry(ctx) {
		return detachTrace(ctx)
	}
	return propagators.Extract(ctx, propagation.HeaderCarrier(h))
}

// WithoutBaggage keeps a downstream instrumented transport from rebuilding a
// Baggage header after the caller has already sanitized the wire headers.
func WithoutBaggage(ctx context.Context) context.Context {
	if baggage.FromContext(ctx).Len() == 0 {
		return ctx
	}
	return baggage.ContextWithoutBaggage(ctx)
}

// InjectTrace excludes baggage from calls to external business destinations.
func InjectTrace(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	clearTraceHeaders(h)
	if privateTelemetry(ctx) {
		return
	}
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(h))
}

// Serialize deliberately omits baggage from persistent records. Use the W3C
// encoder for flags and version normalization, including on sampled-out spans.
func Serialize(ctx context.Context) (parent, state string) {
	if privateTelemetry(ctx) || !trace.SpanContextFromContext(ctx).IsValid() {
		return "", ""
	}
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	state = c.Get("tracestate")
	if len(state) > 512 {
		state = ""
	}
	return c.Get("traceparent"), state
}

func Restore(ctx context.Context, parent, state string) context.Context {
	if privateTelemetry(ctx) {
		return detachTrace(ctx)
	}
	if len(parent) != 55 {
		return ctx
	}
	if len(state) > 512 {
		state = ""
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent, "tracestate": state})
}

// Carry retains local parentage for a detached job, leaving its cancellation,
// deadlines and application-specific request values under the worker's control.
func Carry(to, from context.Context) context.Context {
	if privateTelemetry(to) {
		return detachTrace(to)
	}
	if privateTelemetry(from) {
		if scope, ok := traffic.FromContext(to); ok && scope.Class == traffic.Live {
			return to
		}
		return IsolateDrillIngress(to)
	}
	if !trace.SpanContextFromContext(from).IsValid() {
		return to
	}
	return trace.ContextWithSpan(to, trace.SpanFromContext(from))
}

func Link(span trace.Span, parent, state string) {
	if span == nil || !span.IsRecording() {
		return
	}
	child := trace.SpanContextFromContext(Restore(context.Background(), parent, state))
	parentSpan := span.SpanContext()
	if child.IsValid() && (child.TraceID() != parentSpan.TraceID() || child.SpanID() != parentSpan.SpanID()) {
		span.AddLink(trace.Link{SpanContext: child})
	}
}
