package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

func memorySpans(t *testing.T, capture bool) *Provider {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	cfg := Config{Exporter: "memory"}
	if capture {
		cfg.ContentCaptureMode = "REDACTED_SAMPLED"
		cfg.ContentSampleRatio = 1
	}
	p, err := Init(t.Context(), "lamp-test", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return p
}

func TestNoExporterIsInert(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	ctx := t.Context()
	p, err := Init(ctx, "lamp-test", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(ctx)
	if p.Reader != nil || p.Recorder != nil || Enabled() || CaptureFor(disabledSpan) {
		t.Fatal("default configuration installed instrumentation")
	}
	if n := testing.AllocsPerRun(1000, func() {
		work, span := Start(ctx, "nothing", Step(1), Agent("dot-default"))
		_, model := StartGenAI(work, "chat", "openai", "model")
		Serialize(work)
		Content(span, "gen_ai.input.messages", "private")
		End(model, nil)
		End(span, nil)
	}); n != 0 {
		t.Errorf("disabled path allocates %v times", n)
	}
	if _, err := Init(ctx, "lamp-test", Config{Exporter: "invalid"}); err == nil {
		t.Fatal("invalid exporter accepted")
	}
}

func TestSpanPrivacyAndModelReceipts(t *testing.T) {
	for _, capture := range []bool{false, true} {
		t.Run(fmt.Sprint(capture), func(t *testing.T) {
			p := memorySpans(t, capture)
			ctx, span := StartGenAI(WithAgentID(t.Context(), "dot-default"), "chat", "openai", "test-model")
			Content(span, "gen_ai.input.messages", "user_prompt user@example.org\nX-Lamp-App-Key: app-credential\nAuthorization: Bearer header-credential")
			Content(span, "gen_ai.output.messages", "tool_output\n{\"cookie\":[\"session=cookie-credential\"]}\nhttps://assets.invalid/path?sig=link-credential")
			Content(span, "gen_ai.tool.call.result", "{\n \"X-Lamp-Agent-Passport\": [\n \"first-credential\",\n \"second-credential\"\n ]\n}")
			Content(span, "form", "{\"_csrf\":\"form-credential\"}")
			Content(span, "browser", "X-XSRF: header-credential")
			Content(span, "oversized", strings.Repeat("x", 4097))
			RecordUsage(ctx, span, 100, 25, 4)
			Response(span, "model-sk-1234567890", "stop", "raw finish payload")
			at := time.Now()
			FirstToken(span, at)
			End(span, errors.New("sensitive provider error"))
			spans := p.Recorder.Ended()
			if len(spans) != 1 {
				t.Fatal("expected exactly one model span")
			}
			s := spans[0]
			if s.Status().Code != codes.Error || s.Status().Description != "" || len(s.Events()) != 1 || s.Events()[0].Name != "gen_ai.first_token" || !s.Events()[0].Time.Equal(at) {
				t.Fatal("missing safe error status or exact first token event")
			}
			fields := map[string]string{}
			for _, a := range s.Attributes() {
				fields[string(a.Key)] = a.Value.Emit()
			}
			if fields["lamp.agent_id"] != "dot-default" || fields["gen_ai.usage.input_tokens"] != "100" || fields["lamp.usage.cached_input_tokens"] != "25" || fields["gen_ai.usage.output_tokens"] != "4" {
				t.Fatal("missing provider receipt")
			}
			all := fmt.Sprint(fields, s.Events(), s.Status())
			for _, secret := range []string{"user@example.org", "-credential", "sk-1234567890", "raw finish payload", "sensitive provider error", "oversized"} {
				if strings.Contains(all, secret) {
					t.Errorf("found forbidden material in span")
				}
			}
			if strings.Contains(all, "user_prompt") != capture || strings.Contains(all, "tool_output") != capture {
				t.Error("unexpected capture policy")
			}
		})
	}
}

func TestHTTPAndDurablePropagation(t *testing.T) {
	p := memorySpans(t, false)
	var h = http.Header{"Traceparent": {"00-1234567890abcdef1234567890abcdef-1234567890abcdef-01"}, "Tracestate": {"site=vendor"}, "Baggage": {"client=blue"}}
	incoming := otel.GetTextMapPropagator().Extract(t.Context(), propagation.HeaderCarrier(h))
	ctx, root := Start(incoming, "origin")
	server := httptest.NewServer(Middleware("server", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if baggage.FromContext(r.Context()).Member("client").Value() != "blue" {
			t.Error("missing W3C baggage")
		}
		if _, ok := w.(http.Flusher); !ok {
			t.Error("streaming writer lost flusher")
		}
		if _, ok := w.(http.Hijacker); !ok {
			t.Error("websocket writer lost hijacker")
		}
		parent, state := Serialize(r.Context())
		if state != "site=vendor" {
			t.Error("missing W3C trace state")
		}
		work := Restore(t.Context(), parent, state)
		if baggage.FromContext(work).Len() != 0 {
			t.Error("durable context persisted baggage")
		}
		_, child := Start(work, "child")
		childContext := trace.ContextWithSpan(work, child)
		parent, state = Serialize(childContext)
		End(child, nil)
		_, resume := Start(work, "resume")
		Link(resume, parent, state)
		Link(resume, "invalid", state)
		End(resume, nil)
		w.WriteHeader(204)
	})))
	defer server.Close()
	client := http.Client{Transport: Transport(nil)}
	defer client.CloseIdleConnections()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/private-path?access_token=private-value", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	End(root, nil)
	if request.Header.Get("Traceparent") != "" {
		t.Error("caller request was modified")
	}
	InjectTrace(ctx, h)
	if h.Get("Baggage") != "" || h.Get("Tracestate") != "site=vendor" {
		t.Fatal("unexpected external header set")
	}
	ids := map[string]trace.SpanID{}
	parents := map[string]trace.SpanID{}
	for _, s := range p.Recorder.Ended() {
		if s.SpanContext().TraceID().String() != "1234567890abcdef1234567890abcdef" || strings.Contains(fmt.Sprint(s.Attributes()), "private-") {
			t.Errorf("invalid trace or metadata in %s", s.Name())
		}
		ids[s.Name()] = s.SpanContext().SpanID()
		parents[s.Name()] = s.Parent().SpanID()
		if s.Name() == "resume" && (len(s.Links()) != 1 || s.Links()[0].SpanContext.SpanID() != ids["child"]) {
			t.Error("barrier link lost")
		}
	}
	if len(ids) != 5 || parents["http.client"] != ids["origin"] || parents["server"] != ids["http.client"] || parents["child"] != ids["server"] || parents["resume"] != ids["server"] {
		t.Fatal("incorrect trace hierarchy")
	}
}

func TestDurableContextLimitsAndDetachedJob(t *testing.T) {
	const parent = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01"
	state := "one=" + strings.Repeat("a", 255) + ",two=" + strings.Repeat("b", 255)
	ctx := t.Context()
	if got, saved := Serialize(Restore(ctx, parent, state)); got != parent || saved != "" {
		t.Fatal("oversized tracestate must leave parent usable")
	}
	type requestKey struct{}
	req, cancel := context.WithCancel(context.WithValue(Restore(ctx, parent, "a=b"), requestKey{}, "request-only"))
	cancel()
	detached := Carry(ctx, req)
	if got, saved := Serialize(detached); got != parent || saved != "a=b" || detached.Err() != nil || detached.Value(requestKey{}) != nil {
		t.Fatal("trace context must be detached from request cancellation and private values")
	}
	if got, _ := Serialize(Restore(ctx, strings.ToUpper(parent), "")); got != "" {
		t.Fatal("invalid W3C parent accepted")
	}
}

type grpcCollector struct {
	collector.UnimplementedTraceServiceServer
	received chan *collector.ExportTraceServiceRequest
}

func (c *grpcCollector) Export(_ context.Context, r *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	c.received <- r
	return &collector.ExportTraceServiceResponse{}, nil
}

func TestGRPCShutdownDrainsSpans(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	c := &grpcCollector{received: make(chan *collector.ExportTraceServiceRequest, 1)}
	collector.RegisterTraceServiceServer(server, c)
	go server.Serve(ln)
	defer server.Stop()
	for _, key := range []string{"LAMP_TELEMETRY_EXPORTER", "OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"} {
		t.Setenv(key, "")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+ln.Addr().String())
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	p, err := Init(ctx, "lamp-runtime", Config{Exporter: "otlp_grpc"})
	if err != nil {
		t.Fatal(err)
	}
	_, span := Start(ctx, "flush")
	End(span, nil)
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case req := <-c.received:
		if len(req.ResourceSpans) != 1 || req.ResourceSpans[0].ScopeSpans[0].Spans[0].Name != "flush" {
			t.Error("wrong OTLP payload")
		}
	default:
		t.Error("shutdown returned before the export")
	}
}
