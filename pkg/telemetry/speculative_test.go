package telemetry

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestSpeculativeMetricsAndSpans(t *testing.T) {
	p := memorySpans(t, true)
	ctx, parent := Start(t.Context(), "runtime.request")
	for stage, outcome := range map[string]string{"window": "hit", "memory": "miss", "computer": "shed", "tool": "hit"} {
		work, span := StartPrewarm(ctx, stage)
		RecordPrewarm(work, stage, outcome)
		End(span, nil)
	}
	const private = "user@example.invalid draft"
	_, invalid := StartPrewarm(ctx, private)
	End(invalid, nil)
	RecordPrewarm(ctx, private, "hit")
	RecordPrewarm(ctx, "tool", private)
	RecordSpeculativeHit(ctx, "web_search", 80250*time.Microsecond)
	RecordSpeculativeHit(ctx, "file_read", -time.Second)
	RecordSpeculativeHit(ctx, private, time.Millisecond)
	End(parent, nil)
	spans := p.Recorder.Ended()
	if len(spans) != 5 {
		t.Fatalf("recorded %d spans", len(spans))
	}
	for _, s := range spans[:4] {
		stage := strings.TrimPrefix(s.Name(), "lamp.speculative.prewarm.")
		if !knownStage(stage) || s.Parent().SpanID() != parent.SpanContext().SpanID() ||
			len(s.Attributes()) != 1 || s.Attributes()[0] != attribute.String("lamp.speculative.stage", stage) {
			t.Fatalf("wrong stage or parent on %q", s.Name())
		}
	}
	data := observations(t, p.Reader)
	hist := data["lamp_speculative_saved_latency_ms"].(metricdata.Histogram[float64])
	if len(hist.DataPoints) != 1 || hist.DataPoints[0].Count != 2 || hist.DataPoints[0].Sum != 81.25 {
		t.Fatalf("incorrect savings: %+v", hist)
	}
	w := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	text := w.Body.String()
	if strings.Contains(text, private) || strings.Contains(text, "file_read") {
		t.Fatal("unexpected sensitive or invalid series")
	}
	for _, line := range []string{
		`lamp_speculative_prewarm_total{outcome="hit",stage="window"} 1`,
		`lamp_speculative_prewarm_total{outcome="miss",stage="memory"} 1`,
		`lamp_speculative_prewarm_total{outcome="shed",stage="computer"} 1`,
		`lamp_speculative_prewarm_total{outcome="hit",stage="tool"} 1`,
		`lamp_speculative_tool_Hits_total{tool_name="web_search"} 1`,
		`lamp_speculative_tool_Hits_total{tool_name="other"} 1`,
		"lamp_speculative_saved_latency_ms_sum 81.25",
	} {
		if !strings.Contains(text, "\n"+line+"\n") {
			t.Errorf("missing metric %q", line)
		}
	}
}
