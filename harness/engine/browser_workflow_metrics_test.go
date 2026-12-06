package engine

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Check the complete dispatch path so polling, replay and commit cannot each
// count the same workflow receipt.
func assertWorkflowMetrics(t *testing.T, outcome string) func() {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return func() {
		t.Helper()
		w := httptest.NewRecorder()
		telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		body := w.Body.String()
		const runs = "lamp_crystallized_workflow_runs_total"
		if strings.Count(body, "\n"+runs+"{") != 1 || !strings.Contains(body, "\n"+runs+`{outcome="`+outcome+`"} 1`+"\n") {
			t.Errorf("expected a single committed %q workflow outcome", outcome)
		}
		if outcome == browserflow.DOMDriftFallback && strings.Contains(body, "lamp_crystallized_workflow_saved_") {
			t.Error("fallback claimed fast-path savings")
		}
		if outcome == browserflow.FastSuccess {
			for _, line := range []string{
				"lamp_crystallized_workflow_saved_tokens_total 1400",
				"lamp_crystallized_workflow_saved_latency_ms_count 1",
				"lamp_crystallized_workflow_saved_latency_ms_sum 2100",
			} {
				if !strings.Contains(body, "\n"+line+"\n") {
					t.Errorf("expected measured workflow savings %q", line)
				}
			}
		}
	}
}
