package telemetry

import (
	"net/http"

	"github.com/felixge/httpsnoop"
	"github.com/lamp-agent/lampos/pkg/fault"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Middleware takes a stable operation name. Request paths, query parameters,
// IP addresses and headers can contain private content and are never exported.
func Middleware(name string, next http.Handler) http.Handler {
	next = fault.Guard(next, TraceID, ReportPanic, AuditAccessDenied)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := active.Load()
		if p == nil && r.Header.Get("Traceparent") == "" && r.Header.Get("Baggage") == "" {
			next.ServeHTTP(w, r)
			return
		}
		ctx := Extract(r.Context(), r.Header)
		if p == nil {
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		ctx, span := p.startSpan(ctx, name, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(method(r.Method)))
		defer End(span, nil)
		// Preserve optional ResponseWriter capabilities for SSE and upgrades.
		m := httpsnoop.CaptureMetrics(next, w, r.WithContext(ctx))
		span.SetAttributes(attribute.Int64("http.response.body.size", m.Written))
		recordStatus(span, m.Code, http.StatusInternalServerError)
	})
}

func method(value string) attribute.KeyValue {
	switch value {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions, http.MethodConnect, http.MethodTrace:
	default:
		value = "_OTHER"
	}
	return attribute.String("http.request.method", value)
}

func recordStatus(span trace.Span, status, errorThreshold int) {
	span.SetAttributes(attribute.Int("http.response.status_code", status))
	if status >= errorThreshold {
		span.SetStatus(codes.Error, "")
	}
}

type transport struct{ base http.RoundTripper }

// Transport wraps an internal client. It leaves ownership of the response
// body (including upgraded, bidirectional connections) with the caller.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if _, ok := base.(*transport); ok {
		return base
	}
	return &transport{base: base}
}

func (t *transport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx := r.Context()
	if privateTelemetry(ctx) {
		req := r.Clone(detachTrace(ctx))
		clearTraceHeaders(req.Header)
		return t.base.RoundTrip(req)
	}
	p := active.Load()
	if p == nil && !trace.SpanContextFromContext(ctx).IsValid() && baggage.FromContext(ctx).Len() == 0 {
		return t.base.RoundTrip(r)
	}
	var span trace.Span
	if p != nil {
		ctx, span = p.startSpan(ctx, "http.client", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(method(r.Method)))
	}
	req := r.Clone(ctx)
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	Inject(ctx, req.Header)
	resp, err := t.base.RoundTrip(req)
	if span != nil {
		if resp != nil {
			recordStatus(span, resp.StatusCode, http.StatusBadRequest)
		}
		End(span, err)
	}
	return resp, err
}
