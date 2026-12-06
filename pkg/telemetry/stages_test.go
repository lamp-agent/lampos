package telemetry

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestStageLabelsAndCostAnomalies(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := WithAgentID(t.Context(), "coordinator")
	want := map[Stage]bool{StageGateway: true, StageContext: true, StageMemory: true, StageSandbox: true, StageLLM: true, StageTool: true, StageEnrichment: true}
	for stage := range want {
		if stage == StageLLM {
			RecordTTFT(ctx, 1250*time.Microsecond)
		} else {
			RecordStage(ctx, "coordinator", stage, 1250*time.Microsecond)
		}
	}
	RecordStage(ctx, "coordinator", "arbitrary-label", time.Second)
	RecordStage(ctx, "coordinator", StageMemory, -time.Second)
	RecordMultiAgentCostAnomaly(ctx, "coordinator")
	data := observations(t, reader)
	h := data["lamp_turn_stage_duration_ms"].(metricdata.Histogram[float64])
	for _, p := range h.DataPoints {
		agent, _ := p.Attributes.Value("agent_id")
		label, _ := p.Attributes.Value("stage")
		stage := Stage(label.AsString())
		if !want[stage] || agent.AsString() != "coordinator" || p.Attributes.Len() != 2 || p.Count != 1 || p.Sum != 1.25 {
			t.Fatalf("unexpected sample %+v", p)
		}
		delete(want, stage)
	}
	if len(want) > 0 {
		t.Fatalf("missing stages %v", want)
	}
	anomalies := data["lamp_multiagent_cost_anomaly_total"].(metricdata.Sum[int64])
	if !anomalies.IsMonotonic || len(anomalies.DataPoints) != 1 || anomalies.DataPoints[0].Value != 1 {
		t.Fatalf("unexpected anomaly count %+v", anomalies)
	}
	for _, name := range []string{"lamp_go_goroutines", "lamp_go_gc_cycles", "lamp_go_heap_bytes"} {
		g, ok := data[name].(metricdata.Gauge[int64])
		if !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value < 0 || (name != "lamp_go_gc_cycles" && g.DataPoints[0].Value == 0) {
			t.Fatalf("invalid gauge %s = %+v", name, g)
		}
	}
}

func TestSubTickLatencyIsAnObservation(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := t.Context()
	RecordTTFA(ctx, 0)
	RecordStage(ctx, "dot-default", StageGateway, 0)
	data := observations(t, reader)
	for _, name := range []string{"lamp_realtime_ttfa_ms", "lamp_turn_stage_duration_ms"} {
		h, ok := data[name].(metricdata.Histogram[float64])
		if !ok || len(h.DataPoints) != 1 || h.DataPoints[0].Count != 1 || h.DataPoints[0].Sum != 0 {
			t.Fatalf("%s should have one zero-valued sample: %+v", name, h.DataPoints)
		}
	}
}

func TestAdminProfilesRequireDirectLoopbackAndToken(t *testing.T) {
	memoryMetrics(t)
	token := strings.Repeat("k", 32)
	server := httptest.NewServer(adminHandler(token))
	defer server.Close()
	for _, tt := range []struct {
		path, auth, forwarded string
		status                int
	}{
		{"/debug/pprof/", "", "", 401},
		{"/metrics", "wrong", "", 401},
		{"/debug/pprof/heap", token, "127.0.0.1", 404},
		{"/debug/pprof/", token, "", 200},
		{"/debug/pprof/goroutine", token, "", 200},
		{"/debug/pprof/cmdline", token, "", 404},
		{"/debug/pprof/profile?seconds=31", token, "", 400},
		{"/debug/pprof/trace?seconds=-1", token, "", 400},
		{"/metrics", token, "", 200},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+tt.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tt.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tt.auth)
		}
		if tt.forwarded != "" {
			req.Header.Set("X-Forwarded-For", tt.forwarded)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tt.status || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s status %d, error %v", tt.path, res.StatusCode, err)
		}
		if tt.status == 200 && tt.path == "/debug/pprof/goroutine" && !bytes.HasPrefix(body, []byte{0x1f, 0x8b}) {
			t.Fatal("missing gzip profile")
		}
		if tt.status == 200 && tt.path == "/metrics" && !bytes.Contains(body, []byte("lamp_go_goroutines ")) {
			t.Fatal("missing runtime scrape")
		}
	}
	r := httptest.NewRequest("GET", "http://127.0.0.1/debug/pprof/", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	adminHandler(token).ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatal("non-loopback peer admitted")
	}
	w = httptest.NewRecorder()
	WithLocalMetrics(http.NotFoundHandler()).ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatal("profiles exposed on service mux")
	}
	if _, pattern := http.DefaultServeMux.Handler(r); pattern != "" {
		t.Fatalf("global pprof registration %s", pattern)
	}
}

func TestAdminServiceOptInAndCleanup(t *testing.T) {
	t.Setenv("LAMP_ADMIN_LISTEN", "")
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	t.Setenv("LAMP_METRICS_LISTEN", "")
	t.Setenv("LAMP_ADMIN_TOKEN", "")
	if stop, err := startAdmin(t.Context(), Config{}); err != nil || stop != nil {
		t.Fatal("admin enabled by default")
	}
	w := httptest.NewRecorder()
	adminMetrics().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "lamp_go_heap_bytes ") || Enabled() {
		t.Fatal("missing runtime gauges without SDK")
	}
	for _, addr := range []string{"127.0.0.1:0", "0.0.0.0:0", "localhost:0", "[::]:0"} {
		if addr != "127.0.0.1:0" {
			t.Setenv("LAMP_ADMIN_TOKEN", strings.Repeat("x", 32))
		}
		if stop, err := StartService(t.Context(), "admin-test", Config{Exporter: "memory", AdminListen: addr}); err == nil {
			stop()
			t.Fatalf("unsafe admin config accepted %s", addr)
		}
		if Enabled() {
			t.Fatal("failed admin setup left SDK running")
		}
	}
	t.Setenv("LAMP_ADMIN_TOKEN", "")
	t.Setenv("LAMP_TEST_ADMIN_SECRET", strings.Repeat("x", 32))
	stop, err := StartService(t.Context(), "admin-test", Config{Exporter: "memory", AdminListen: "127.0.0.1:0", AdminTokenEnv: "LAMP_TEST_ADMIN_SECRET"})
	if err != nil {
		t.Fatal(err)
	}
	stop()
	stop()
	if Enabled() {
		t.Fatal("shutdown left SDK active")
	}
}
