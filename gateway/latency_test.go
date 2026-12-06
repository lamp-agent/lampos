package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// A text turn with real streaming transport, storage and tool dispatch. It
// requires neither a sandbox nor a BFF slot, so neither may emit a sample.
func TestPersonalTurnStageWaterfall(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "gateway-stage", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch calls.Add(1) {
		case 1:
			io.WriteString(w, `data: {"model":"fixture","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"search","type":"function","function":{"name":"search_memory","arguments":"{\"query\":\"lavender\"}"}}]},"finish_reason":"tool_calls"}]}

`)
		case 2:
			io.WriteString(w, `data: {"model":"fixture","choices":[{"index":0,"delta":{"content":"Finished."},"finish_reason":"stop"}]}

`)
		default:
			t.Error("unexpected model retry")
		}
		io.WriteString(w, `data: {"choices":[],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34}}

data: [DONE]

`)
	}))
	defer model.Close()
	h := testAPIWithChat(t, Roles{Gateway: true, Harness: true, Realtime: true}, providers.Endpoint{Protocol: "openai-chat", Model: "fixture", BaseURL: model.URL + "/v1", MaxConcurrency: 1, Timeout: 5 * time.Second})
	requestAPI(t, h, "POST", "/v1/me/bootstrap", "alice-secret", "", "", 200)
	resp := requestAPI(t, h, "POST", "/v1/me/dot/messages", "alice-secret", `{"text":"remember lavender"}`, "text/event-stream", 200)
	if calls.Load() != 2 || !strings.Contains(resp.Body.String(), "Finished.") {
		t.Fatalf("incomplete turn %s", resp.Body)
	}
	var data metricdata.ResourceMetrics
	if err := p.Reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "lamp_turn_stage_duration_ms" {
				continue
			}
			for _, sample := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				agent, _ := sample.Attributes.Value("agent_id")
				if agent.AsString() != "dot-default" {
					continue
				}
				stage, _ := sample.Attributes.Value("stage")
				if sample.Count == 0 || sample.Sum < 0 {
					t.Fatalf("invalid stage sample %+v", sample)
				}
				got[stage.AsString()] += sample.Count
			}
		}
	}
	if len(got) != 5 || got["1_gateway_auth_quota"] != 1 || got["2_context_hydration"] < 1 || got["3_memory_recall"] < 1 || got["5_llm_ttft"] != 2 || got["6_tool_and_subagent_exec"] != 1 {
		t.Fatalf("unexpected observed stages %v", got)
	}
}
