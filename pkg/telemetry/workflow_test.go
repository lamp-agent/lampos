package telemetry

import (
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/browserflow"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestWorkflowMetricsUseMeasuredBaselinesOnly(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := t.Context()
	const private = "private.example/user/identifier"
	sample := WorkflowMeasurement{SourceTokens: 800, SourceDuration: 2 * time.Second, ReplayDuration: 874500 * time.Microsecond}
	RecordCrystallizedWorkflow(ctx, private, sample)
	RecordCrystallizedWorkflow(ctx, browserflow.DOMDriftFallback, sample)
	RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, WorkflowMeasurement{})
	RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, WorkflowMeasurement{SourceTokens: -1, SourceDuration: time.Minute})
	RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, WorkflowMeasurement{ReplayDuration: time.Second})
	unknown := observations(t, reader)
	if unknown["lamp_crystallized_workflow_saved_tokens_total"] != nil || unknown["lamp_crystallized_workflow_saved_latency_ms"] != nil {
		t.Fatal("drift or missing measurements claimed savings")
	}
	RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, sample)
	RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, WorkflowMeasurement{SourceDuration: time.Second, ReplayDuration: 2 * time.Second})
	data := observations(t, reader)
	latency, ok := data["lamp_crystallized_workflow_saved_latency_ms"].(metricdata.Histogram[float64])
	if !ok || len(latency.DataPoints) != 1 || latency.DataPoints[0].Count != 2 ||
		latency.DataPoints[0].Sum != 1125.5 || latency.DataPoints[0].Attributes.Len() != 0 {
		t.Fatalf("incorrect saved latency: %+v", latency)
	}
	w := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if strings.Contains(body, private) {
		t.Fatal("unregistered outcome exported")
	}
	for _, line := range []string{
		`lamp_crystallized_workflow_runs_total{outcome="fast_success"} 5`,
		`lamp_crystallized_workflow_runs_total{outcome="dom_drift_fallback"} 1`,
		"lamp_crystallized_workflow_saved_tokens_total 800",
		"lamp_crystallized_workflow_saved_latency_ms_sum 1125.5",
		"lamp_crystallized_workflow_saved_latency_ms_count 2",
	} {
		if !strings.Contains(body, "\n"+line+"\n") {
			t.Errorf("missing workflow metric %q", line)
		}
	}
}

func TestWorkflowMetricsConcurrentConsumption(t *testing.T) {
	reader := memoryMetrics(t)
	ctx := t.Context()
	sample := WorkflowMeasurement{SourceTokens: 10, SourceDuration: 3 * time.Millisecond, ReplayDuration: time.Millisecond}
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				RecordCrystallizedWorkflow(ctx, browserflow.FastSuccess, sample)
				RecordCrystallizedWorkflow(ctx, browserflow.DOMDriftFallback, sample)
			}
		}()
	}
	wg.Wait()
	data := observations(t, reader)
	runs := data["lamp_crystallized_workflow_runs_total"].(metricdata.Sum[int64])
	tokens := data["lamp_crystallized_workflow_saved_tokens_total"].(metricdata.Sum[int64])
	if len(runs.DataPoints) != 2 || runs.DataPoints[0].Value != 200 || runs.DataPoints[1].Value != 200 ||
		len(tokens.DataPoints) != 1 || tokens.DataPoints[0].Value != 2000 || tokens.DataPoints[0].Attributes.Len() != 0 {
		t.Fatal("concurrent workflow receipts miscounted")
	}
}
