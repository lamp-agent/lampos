package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestLangfuseChildAttributesOnWire(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "langfuse")
	t.Setenv("LAMP_LANGFUSE_PUBLIC_KEY", "pk-test")
	t.Setenv("LAMP_LANGFUSE_SECRET_KEY", "private-test")
	t.Setenv("LAMP_CONTENT_CAPTURE_MODE", "REDACTED_SAMPLED")
	t.Setenv("LAMP_CONTENT_SAMPLE_RATIO", "1")
	t.Setenv("LAMP_RELEASE", "2026.12")
	t.Setenv("LAMP_COST_ANOMALY_MULTIPLIER", "3.25")
	var mu sync.Mutex
	var spans []*tracepb.Span
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		public, secret, ok := r.BasicAuth()
		if r.Method != http.MethodPost || r.URL.RequestURI() != "/api/public/otel/v1/traces" || !ok || public != "pk-test" || secret != "private-test" || r.Header.Get("Content-Type") != "application/x-protobuf" || r.Header.Get("Baggage") != "" {
			t.Error("incorrect OTLP request or authentication")
		}
		raw, err := io.ReadAll(r.Body)
		var export collector.ExportTraceServiceRequest
		if err != nil || proto.Unmarshal(raw, &export) != nil {
			t.Error("invalid OTLP trace payload")
			w.WriteHeader(400)
			return
		}
		for _, v := range []string{"private-test", "sk-small", "person@example.org", "Bearer credentials", "https://private.invalid"} {
			if bytes.Contains(raw, []byte(v)) {
				t.Error("private data in OTLP payload")
			}
		}
		mu.Lock()
		for _, res := range export.ResourceSpans {
			for _, scope := range res.ScopeSpans {
				spans = append(spans, scope.Spans...)
			}
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	t.Setenv("LAMP_LANGFUSE_HOST", server.URL+"/")
	p, err := Init(t.Context(), "lamp-test", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	if CostAnomalyMultiplier() != 3.25 {
		t.Error("missing configured multiplier")
	}
	ctx := WithCorrelation(t.Context(), Correlation{AppID: "mobile", UserID: "user-47", AgentID: "dot", AgentName: "Dot", AgentVersion: 4, RunID: "r1", Topology: "GROUP", SessionID: "s1", Canary: true})
	ctx, root := Start(ctx, "invoke_agent")
	_, retrieve := Start(ctx, "retriever")
	End(retrieve, nil)
	_, chat := StartGenAI(ctx, "chat", "openai", "test")
	Content(chat, "gen_ai.input.messages", "prompt sk-small person@example.org Bearer credentials https://private.invalid")
	End(chat, nil)
	// Instrumentation outside lamp's wrappers must receive the same metadata.
	_, raw := otel.Tracer("test").Start(ctx, "execute_tool")
	raw.End()
	End(root, nil)
	if err := p.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if CostAnomalyMultiplier() != 5 {
		t.Error("stale multiplier after shutdown")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(spans) != 4 {
		t.Fatalf("got %d observations", len(spans))
	}
	wantKind := map[string]string{"invoke_agent": "agent", "retriever": "retriever", "chat": "generation", "execute_tool": "tool"}
	for _, span := range spans {
		attrs := map[string]string{}
		var tags []string
		for _, kv := range span.Attributes {
			attrs[kv.Key] = kv.Value.GetStringValue()
			if kv.Key == "langfuse.trace.tags" {
				for _, v := range kv.Value.GetArrayValue().Values {
					tags = append(tags, v.GetStringValue())
				}
			}
		}
		if !slices.Equal(tags, []string{"app_id:mobile", "topology:GROUP", "canary:true"}) {
			t.Errorf("missing trace tags on %q", span.Name)
		}
		for key, want := range map[string]string{
			"langfuse.user.id": "user-47", "langfuse.session.id": "s1", "langfuse.release": "2026.12", "langfuse.version": "dot@v4",
			"langfuse.trace.name": "invoke_agent dot", "langfuse.observation.type": wantKind[span.Name], "gen_ai.conversation.id": "s1",
			"gen_ai.agent.id": "dot", "gen_ai.agent.name": "Dot", "gen_ai.operation.name": span.Name,
		} {
			if attrs[key] != want {
				t.Errorf("%s: missing or incorrect %s", span.Name, key)
			}
		}
		if span.Name == "chat" && !strings.HasPrefix(attrs["gen_ai.input.messages"], "prompt [redacted]") {
			t.Error("redacted chat message missing")
		}
	}
}

func TestCaptureSelectionAndBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, mode, app, session string
		ratio                    float64
		capture, pii             bool
	}{
		{"default", "", "app", "session", 1, false, false},
		{"off", "NONE", "app", "session", 1, false, false},
		{"unsampled", "REDACTED_SAMPLED", "other", "other", 0, false, false},
		{"app", "REDACTED_SAMPLED", "app", "other", 0, true, false},
		{"session", "REDACTED_SAMPLED", "other", "session", 0, true, false},
		{"sampled", "REDACTED_SAMPLED", "other", "other", 1, true, false},
		{"dev", "FULL_DEV", "other", "other", 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
			p, err := Init(t.Context(), "lamp-test", Config{Exporter: "memory", ContentCaptureMode: tc.mode, ContentSampleRatio: tc.ratio, DebugAppIDs: []string{"app"}, DebugSessionIDs: []string{"session"}})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Shutdown(context.Background())
			ctx := Extract(t.Context(), http.Header{"Baggage": {"app_id=app,session_id=session"}})
			ctx, parent := Start(ctx, "invoke_agent", App(tc.app), Session(tc.session), User("private@example.com"), Agent("agent"), Version(2))
			_, span := Start(Carry(t.Context(), ctx), "chat")
			if CaptureFor(span) != tc.capture {
				t.Error("unexpected capture eligibility")
			}
			Content(span, "message", "visible sk-demo person@example.com https://private.invalid")
			Content(span, "oversized", strings.Repeat("x", MaxContentBytes+1))
			End(span, nil)
			End(parent, nil)
			for _, s := range p.Recorder.Ended() {
				for _, a := range s.Attributes() {
					if strings.Contains(a.Value.Emit(), "private@example.com") {
						t.Error("private user ID leaked")
					}
					if a.Key == "oversized" {
						t.Error("oversized field retained")
					}
				}
			}
			var msg string
			for _, a := range p.Recorder.Ended()[0].Attributes() {
				if a.Key == "message" {
					msg = a.Value.AsString()
				}
			}
			if strings.Contains(msg, "visible") != tc.capture || strings.Contains(msg, "person@example.com") != tc.pii || strings.Contains(msg, "sk-demo") || strings.Contains(msg, "private.invalid") {
				t.Error("unexpected free-text policy")
			}
		})
	}
}

func TestInvalidObservabilityConfig(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector.example.org")
	for _, cfg := range []Config{
		{ContentCaptureMode: "ALL"}, {ContentSampleRatio: -.1}, {ContentSampleRatio: 1.1}, {ContentSampleRatio: math.NaN()}, {CostAnomalyMultiplier: .9}, {CostAnomalyMultiplier: math.Inf(1)},
		{DebugSessionIDs: []string{""}}, {DebugAppIDs: []string{"sk-bad"}},
		{Exporter: "otlp_http", ContentCaptureMode: "FULL_DEV"},
		{Exporter: "langfuse", LangfuseHost: "https://collector.example.org", ContentCaptureMode: "FULL_DEV", LangfusePublicKey: "pk-test", LangfuseSecretKey: "private-test"},
		{Exporter: "langfuse", LangfuseHost: "http://collector.example.org", LangfusePublicKey: "pk-test", LangfuseSecretKey: "private-test"},
		{Exporter: "langfuse", LangfuseHost: "https://private-test@collector.example.org", LangfusePublicKey: "pk-test", LangfuseSecretKey: "private-test"},
		{Exporter: "langfuse", LangfuseHost: "https://collector.example.org"},
	} {
		p, err := Init(t.Context(), "lamp-test", cfg)
		if err == nil {
			p.Shutdown(t.Context())
			t.Error("invalid config accepted")
		} else if strings.Contains(err.Error(), "private-test") {
			t.Error("diagnostic contained secrets")
		}
		b, _ := json.Marshal(cfg)
		if strings.Contains(string(b), "langfuse_public_key") || strings.Contains(string(b), "langfuse_secret_key") {
			t.Error("credential fields in JSON")
		}
	}
}

func TestCostPolicyWithoutExporter(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "none")
	p, err := Init(t.Context(), "lamp-runtime", Config{CostAnomalyMultiplier: 2.75})
	if err != nil {
		t.Fatal(err)
	}
	if Enabled() || p.traces != nil || p.metrics != nil || CostAnomalyMultiplier() != 2.75 {
		t.Error("log-only policy must not install an SDK")
	}
	if err = p.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if CostAnomalyMultiplier() != defaultAnomalyMultiplier {
		t.Error("cost policy survived shutdown")
	}
}

func TestLangfuseNeverFollowsRedirectOrLogsResponseBody(t *testing.T) {
	var forwarded atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/leak" {
			forwarded.Store(true)
			return
		}
		w.Header().Set("Location", "/leak")
		http.Error(w, "collector-echoed-private-key", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	cfg := Config{LangfuseHost: server.URL, LangfusePublicKey: "pk-test", LangfuseSecretKey: "test-secret"}
	exporter, err := cfg.langfuseExporter(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Shutdown(t.Context())
	err = safeExporter{exporter}.ExportSpans(t.Context(), []sdktrace.ReadOnlySpan{tracetest.SpanStub{Name: "test"}.Snapshot()})
	if err == nil || strings.Contains(err.Error(), "private-key") || forwarded.Load() {
		t.Fatal("redirect or error leaked collector data")
	}
}

func TestCaptureSamplingAndOwnerIsolation(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := Init(t.Context(), "lamp-test", Config{ContentCaptureMode: "REDACTED_SAMPLED", ContentSampleRatio: 0.5, DebugSessionIDs: []string{"debug"}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(t.Context())
	var sampled int
	for i := 1; i <= 32; i++ {
		ctx := Restore(t.Context(), fmt.Sprintf("00-0000000000000000%016x-1234567890abcdef-01", i), "")
		ctx, root := Start(ctx, "invoke_agent", User("owner"), Agent("a"), Version(3), Canary(true))
		ctx, child := Start(ctx, "plan", Version(3))
		if CaptureFor(root) != CaptureFor(child) || !CorrelationFrom(ctx).Canary {
			t.Error("inconsistent sampling or lost canary flag")
		}
		if CaptureFor(child) {
			sampled++
		} else {
			debug := WithCorrelation(ctx, Correlation{SessionID: "debug"})
			_, selected := Start(debug, "chat")
			_, other := Start(WithCorrelation(debug, Correlation{UserID: "other"}), "chat")
			if !CaptureFor(selected) || CaptureFor(other) {
				t.Error("debug selector crossed owner boundary")
			}
			End(selected, nil)
			End(other, nil)
		}
		End(child, nil)
		End(root, nil)
	}
	if sampled == 0 || sampled == 32 {
		t.Error("sampling did not mix the complete trace ID")
	}
}
