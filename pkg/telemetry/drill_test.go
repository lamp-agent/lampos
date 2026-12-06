package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
)

func TestDrillDoesNotExportSpansMetricsLogsOrPropagation(t *testing.T) {
	p := memorySpans(t, true)
	carrier := http.Header{}
	carrier.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	carrier.Set("baggage", "test=external")
	remote := Extract(t.Context(), carrier)
	scope, err := traffic.ForOwner("drill_traces", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := traffic.WithContext(remote, scope)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	log := slog.New(NewLogHandler(&logs, nil))
	before := AuditStatus()
	for _, ctx := range []context.Context{owner, IsolateDrillIngress(remote)} {
		req := httptest.NewRequest(http.MethodPost, "/fixture", nil).WithContext(ctx)
		req.Header = carrier.Clone()
		Middleware("gateway.drill", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			ctx, span := StartGenAI(r.Context(), "chat", "openai", "fixture")
			if span.IsRecording() || CaptureFor(span) || trace.SpanContextFromContext(ctx).IsValid() || baggage.FromContext(ctx).Len() != 0 {
				t.Fatal("exportable drill span or propagated parent")
			}
			Content(span, "gen_ai.tool.call.result", "fixture tool args")
			RecordUsage(ctx, span, 100, 2, 10)
			RecordTTFT(ctx, time.Second)
			RecordTTFA(ctx, time.Second)
			RecordSandboxWake(ctx, "COLD", "docker", time.Second)
			RecordRun(ctx, "dot-default", "USER_TURN", "COMPLETED")
			RecordOutbox(ctx, "DELIVERED")
			RecordCacheDegraded(ctx, "fallback")
			RecordIFCBlock(ctx, "policy")
			log.InfoContext(ctx, "fixture record", "user_id", "drill_user")
			for _, fn := range []func(context.Context, http.Header){Inject, InjectTrace} {
				h := carrier.Clone()
				fn(ctx, h)
				if len(h) != 0 {
					t.Fatalf("exported headers=%v", h)
				}
			}
			if parent, state := Serialize(ctx); parent != "" || state != "" {
				t.Fatal("serialized live parent")
			}
			End(span, nil)
		})).ServeHTTP(httptest.NewRecorder(), req)
	}
	if len(p.Recorder.Ended()) != 0 || logs.Len() != 0 || AuditStatus() != before {
		t.Fatalf("production signals: spans=%d logs=%d audit=%+v", len(p.Recorder.Ended()), logs.Len(), AuditStatus())
	}
	for name := range observations(t, p.Reader) {
		switch name {
		case "lamp_gen_ai_tokens_total", "lamp_agent_runs_total", "lamp_turn_stage_duration_ms", "lamp_cache_degraded_total", "lamp_outbox_deliveries_total", "lamp_ifc_blocks_total", "lamp_sandbox_wake_duration_ms", "lamp_gen_ai_ttft_ms", "lamp_realtime_ttfa_ms":
			t.Errorf("drill metric registered: %s", name)
		}
	}
	liveCtx, liveSpan := StartGenAI(t.Context(), "chat", "openai", "fixture")
	Content(liveSpan, "gen_ai.input.messages", "positive control")
	RecordUsage(liveCtx, liveSpan, 3, 1, 2)
	log.InfoContext(liveCtx, "ordinary request")
	End(liveSpan, nil)
	if len(p.Recorder.Ended()) != 1 || logs.Len() == 0 || observations(t, p.Reader)["lamp_gen_ai_tokens_total"] == nil {
		t.Fatal("live recording was suppressed")
	}
}
