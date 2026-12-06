package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func memoryMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := Init(t.Context(), "metrics-test", Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return p.Reader
}

func observations(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Aggregation {
	t.Helper()
	var result metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &result); err != nil {
		t.Fatal(err)
	}
	found := make(map[string]metricdata.Aggregation)
	for _, scope := range result.ScopeMetrics {
		for _, m := range scope.Metrics {
			found[m.Name] = m.Data
		}
	}
	return found
}

func TestGoldenMetricsReaderAndScrape(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := t.Context()
	RecordTTFT(ctx, 1500*time.Microsecond)
	RecordTTFT(ctx, -time.Second)
	RecordTTFA(ctx, 3250*time.Microsecond)
	RecordSandboxWake(ctx, "COLD", "firecracker", 250*time.Millisecond)
	RecordTokens(ctx, "dot-default", 100, 50, 25)
	RecordTokens(ctx, "dot-default", 300, 30, 20)
	comp, err := traffic.ForOwner("app.drill_billing", "drill_participant")
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := traffic.WithContext(ctx, comp)
	if err != nil {
		t.Fatal(err)
	}
	RecordTokens(shadow, "dot-default", 99, 99, 99)
	RecordRun(ctx, "dot-default", "USER_TURN", "WAITING_APPROVAL")
	RecordRun(ctx, "dot-default", "USER_TURN", "COMPLETED")
	RecordOutbox(ctx, "PENDING")
	RecordOutbox(ctx, "DELIVERED")
	RecordCacheDegraded(ctx, "fallback")
	RecordCacheDegraded(ctx, "limited")

	data := observations(t, reader)
	for name, want := range map[string]float64{
		"lamp_gen_ai_ttft_ms": 1.5, "lamp_realtime_ttfa_ms": 3.25, "lamp_sandbox_wake_duration_ms": 250,
	} {
		h, ok := data[name].(metricdata.Histogram[float64])
		if !ok || len(h.DataPoints) != 1 || h.DataPoints[0].Count != 1 || h.DataPoints[0].Sum != want {
			t.Fatalf("%s = %+v, want one measurement of %g ms", name, data[name], want)
		}
	}
	tokens := data["lamp_gen_ai_tokens_total"].(metricdata.Sum[int64])
	wantTokens := map[string]int64{"input": 400, "cached_input": 80, "output": 45}
	if !tokens.IsMonotonic || len(tokens.DataPoints) != 3 {
		t.Fatalf("token series = %+v", tokens)
	}
	for _, p := range tokens.DataPoints {
		typ, _ := p.Attributes.Value(attribute.Key("type"))
		if got := p.Value; got != wantTokens[typ.AsString()] {
			t.Errorf("%s = %d tokens", typ.AsString(), got)
		}
	}
	ratio := data["lamp_prefix_cache_hit_ratio"].(metricdata.Gauge[float64])
	if len(ratio.DataPoints) != 1 || ratio.DataPoints[0].Value != .2 {
		t.Errorf("weighted cache ratio = %+v, want 0.2", ratio.DataPoints)
	}
	// The Prometheus reader must preserve cumulative values after a manual
	// collection, including the requested units and label sets.
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", MetricsHandler())
	server := httptest.NewServer(mux)
	defer server.Close()
	resp, err := server.Client().Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape status %d, err %v", resp.StatusCode, err)
	}
	text := string(body)
	for _, want := range []string{
		"lamp_gen_ai_ttft_ms_sum 1.5", "lamp_realtime_ttfa_ms_sum 3.25",
		`lamp_gen_ai_tokens_total{agent_id="dot-default",type="input"} 400`,
		`lamp_gen_ai_tokens_total{agent_id="dot-default",type="cached_input"} 80`,
		`lamp_gen_ai_tokens_total{agent_id="dot-default",type="output"} 45`,
		`lamp_sandbox_wake_duration_ms_sum{driver="firecracker",from_tier="COLD"} 250`,
		"lamp_prefix_cache_hit_ratio 0.2",
		`lamp_agent_runs_total{agent_id="dot-default",origin="USER_TURN",terminal_status="COMPLETED"} 1`,
		`lamp_outbox_deliveries_total{status="PENDING"} 1`,
		`lamp_outbox_deliveries_total{status="DELIVERED"} 1`,
		`lamp_cache_degraded_total{outcome="fallback"} 1`,
		`lamp_cache_degraded_total{outcome="limited"} 1`,
	} {
		if !strings.Contains(text, "\n"+want+"\n") {
			t.Fatalf("missing %q in scrape\n%s", want, text)
		}
	}
	if strings.Contains(text, "WAITING_APPROVAL") {
		t.Fatal("intermediate state counted as terminal")
	}
}

func TestConcurrentMetricsAndInvalidLabels(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := t.Context()
	const sensitive = "do-not-export@example.invalid"
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				RecordTokens(ctx, sensitive, 5, 9, -1)
				RecordSandboxWake(ctx, sensitive, sensitive, time.Second)
				RecordRun(ctx, sensitive, sensitive, "FAILED")
				RecordOutbox(ctx, sensitive)
				RecordCacheDegraded(ctx, sensitive)
			}
		}()
	}
	wg.Wait()
	data := observations(t, reader)
	ratio := data["lamp_prefix_cache_hit_ratio"].(metricdata.Gauge[float64])
	if ratio.DataPoints[0].Value != 1 {
		t.Error("invalid cached count exceeded input")
	}
	w := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if strings.Contains(body, sensitive) || !strings.Contains(body, `lamp_gen_ai_tokens_total{agent_id="unknown",type="cached_input"} 2000`) {
		t.Fatalf("invalid labels or incomplete concurrent totals\n%s", body)
	}
}

func TestDisabledMetricsDoNotAllocate(t *testing.T) {
	ctx := t.Context()
	if n := testing.AllocsPerRun(100, func() {
		RecordTTFT(ctx, time.Second)
		TimeStage(ctx, "dot-default", StageMemory)()
		RecordMultiAgentCostAnomaly(ctx, "dot-default")
		RecordTTFA(ctx, time.Second)
		RecordTokens(ctx, "dot-default", 2, 1, 1)
		RecordSandboxWake(ctx, "HOT", "docker", time.Millisecond)
		RecordRun(ctx, "dot-default", "USER_TURN", "FAILED")
		RecordOutbox(ctx, "DEAD_LETTER")
		RecordPrewarm(ctx, "memory", "hit")
		RecordSpeculativeHit(ctx, "web_search", time.Millisecond)
		RecordCrystallizedWorkflow(ctx, "fast_success", WorkflowMeasurement{SourceTokens: 100})
		_, span := StartPrewarm(ctx, "window")
		End(span, nil)
	}); n != 0 {
		t.Fatalf("disabled metric recording allocated %v times", n)
	}
	w := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("disabled scrape status = %d", w.Code)
	}
}

func TestScrapeAcrossTelemetryShutdown(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	handler := MetricsHandler()
	ctx := t.Context()
	p, err := Init(ctx, "first", Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	RecordTokens(ctx, "first-agent", 100, 50, 5)
	started := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for i := range 20 {
			RecordTTFT(ctx, time.Second)
			if i == 0 {
				close(started)
			}
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/metrics", nil))
		}
	}()
	<-started
	err = p.Shutdown(ctx)
	<-finished
	if err != nil {
		t.Fatal(err)
	}
	memoryMetrics(t)
	RecordTokens(ctx, "second-agent", 200, 0, 50)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if strings.Contains(body, "first-agent") || !strings.Contains(body, "second-agent") {
		t.Fatalf("scrape retained an old registry\n%s", body)
	}
}
