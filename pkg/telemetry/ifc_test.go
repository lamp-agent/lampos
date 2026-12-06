package telemetry

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func isTainted(span sdktrace.ReadOnlySpan) bool {
	for _, kv := range span.Attributes() {
		if kv == taintedAttribute {
			return true
		}
	}
	return false
}

func TestTaintFollowsInvocationAndDetachedChildren(t *testing.T) {
	p := memorySpans(t, false)
	request, root := Start(t.Context(), "request")
	ctx, first := Start(request, "invoke_agent")
	other, second := Start(request, "invoke_agent")
	NameAgentInvocation(first, "research-agent")
	for _, unsafeID := range []string{"", "untrusted text", "sk-credential-like", "https://example.org"} {
		NameAgentInvocation(second, unsafeID)
	}
	step, stepSpan := Start(ctx, "lamp.agent.step")
	_, before := StartGenAI(step, "chat", "openai", "test")
	End(before, nil)
	work, tool := Start(step, "execute_tool")
	bg := Carry(context.Background(), work)
	_, concurrent := StartGenAI(step, "chat", "openai", "test")
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			MarkTainted(work)
			_, child := StartGenAI(step, "chat", "openai", "test")
			End(child, nil)
		}()
	}
	wg.Wait()
	End(concurrent, nil)
	End(tool, nil)
	End(stepSpan, nil)
	End(first, nil)
	_, detached := StartGenAI(bg, "chat", "openai", "test")
	End(detached, nil)
	_, clean := StartGenAI(other, "chat", "openai", "test")
	End(clean, nil)
	End(second, nil)
	End(root, nil)
	cleanIDs := map[trace.SpanID]bool{}
	for _, span := range []trace.Span{before, second, clean, root} {
		cleanIDs[span.SpanContext().SpanID()] = true
	}
	if got := len(p.Recorder.Ended()); got != 25 {
		t.Fatalf("ended spans = %d", got)
	}
	for _, span := range p.Recorder.Ended() {
		switch span.SpanContext().SpanID() {
		case first.SpanContext().SpanID():
			if span.Name() != "invoke_agent research-agent" {
				t.Fatal("valid agent identifier missing from invocation")
			}
		case second.SpanContext().SpanID():
			if span.Name() != "invoke_agent" {
				t.Fatal("unsafe agent identifier appeared in the span name")
			}
		}
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() || isTainted(span) == cleanIDs[span.SpanContext().SpanID()] {
			t.Errorf("incorrect invocation scope for %s (%s)", span.Name(), span.SpanContext().SpanID())
		}
	}
}

func TestIFCAuditAndBlockUseBoundedReasons(t *testing.T) {
	p := memorySpans(t, true)
	ctx, span := Start(t.Context(), "invoke_agent")
	MarkTainted(ctx)
	RecordIFCAudit(ctx, api.IFCEgressReason)
	if _, exists := observations(t, p.Reader)["lamp_ifc_blocks_total"]; exists {
		t.Fatal("audit changed the block counter")
	}
	RecordIFCBlock(ctx, api.IFCIntentReason)
	const sensitive = "owner@example.invalid private detail"
	RecordIFCBlock(ctx, sensitive)
	End(span, nil)
	events := p.Recorder.Ended()[0].Events()
	if len(events) != 3 {
		t.Fatalf("security event count = %d", len(events))
	}
	for i, reason := range []string{api.IFCEgressReason, api.IFCIntentReason, "unknown"} {
		name := "lamp.security.ifc.block"
		if i == 0 {
			name = "lamp.security.ifc.audit"
		}
		if events[i].Name != name || len(events[i].Attributes) != 1 || events[i].Attributes[0] != attribute.String("lamp.security.reason", reason) {
			t.Errorf("unexpected event %d", i)
		}
	}
	data := observations(t, p.Reader)
	sum := data["lamp_ifc_blocks_total"].(metricdata.Sum[int64])
	if !sum.IsMonotonic || len(sum.DataPoints) != 2 || sum.DataPoints[0].Value != 1 || sum.DataPoints[1].Value != 1 {
		t.Errorf("incorrect IFC block totals")
	}
	w := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if !strings.Contains(body, fmt.Sprintf("lamp_ifc_blocks_total{reason=%q} 1\n", api.IFCIntentReason)) ||
		strings.Contains(body, sensitive) || strings.Contains(body, api.IFCEgressReason) {
		t.Fatal("unexpected audit count or unbounded reason in scrape")
	}
}
