package openai_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func memoryTelemetry(t *testing.T) *telemetry.Provider {
	t.Helper()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "model-test", telemetry.Config{Exporter: "memory"})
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

func verifyReceipt(t *testing.T, s sdktrace.ReadOnlySpan, input, cached, output int64) {
	t.Helper()
	attrs := attribute.NewSet(s.Attributes()...)
	for key, want := range map[attribute.Key]int64{
		"gen_ai.usage.input_tokens": input, "lamp.usage.cached_input_tokens": cached, "gen_ai.usage.output_tokens": output,
	} {
		if got, ok := attrs.Value(key); !ok || got.AsInt64() != want {
			t.Errorf("expected %s = %d, got %v", key, want, got)
		}
	}
}

func observations(t *testing.T, p *telemetry.Provider, name string) (float64, map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := p.Reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	tokens := map[string]int64{}
	var count uint64
	var sum float64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case name:
				for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					sum += dp.Sum
					count += dp.Count
				}
			case "lamp_gen_ai_tokens_total":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					kind, _ := dp.Attributes.Value("type")
					agent, _ := dp.Attributes.Value("agent_id")
					tokens[agent.AsString()+"/"+kind.AsString()] += dp.Value
				}
			}
		}
	}
	if count != 1 {
		t.Fatalf("%s count = %d", name, count)
	}
	return sum, tokens
}

func TestChatTraceFirstFragmentAndCumulativeUsage(t *testing.T) {
	p := memoryTelemetry(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `data: {"model":"actual-model","choices":[{"delta":{"role":"assistant"}}]}

data: {"choices":[{"delta":{"content":"confidential-answer"}}],"usage":{"prompt_tokens":8,"completion_tokens":1}}

data: {"choices":[{"delta":{"content":"!"},"finish_reason":"stop"}]}

data: {"choices":[],"usage":{"prompt_tokens":8,"prompt_tokens_details":{"cached_tokens":5},"completion_tokens":2,"total_tokens":10}}

data: [DONE]

`)
	}))
	defer server.Close()
	client, err := openai.New(endpoint(server.URL), server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	q := providers.ChatRequest{Model: "requested-model", Messages: []providers.Message{
		{Role: api.Tool, ToolCallID: "x", Parts: []providers.Part{{Text: "confidential-tool"}}},
		{Role: api.User, Parts: []providers.Part{{Text: "private@example.invalid Bearer user-secret"}}},
	}}
	ctx := telemetry.WithAgentID(t.Context(), "trace-agent")
	var afterRole, firstText time.Time
	if err := client.Stream(ctx, q, func(d providers.ChatDelta) error {
		if afterRole.IsZero() {
			afterRole = time.Now()
		}
		if d.Text != "" && firstText.IsZero() {
			firstText = time.Now()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	spans := p.Recorder.Ended()
	if len(spans) != 1 {
		t.Fatal("expected exactly one model request")
	}
	s := spans[0]
	metadata := fmt.Sprint(s.Name(), s.Attributes(), s.Events(), s.Status())
	for _, sentinel := range []string{"private@example.invalid", "user-secret", "confidential-answer", "confidential-tool"} {
		if strings.Contains(metadata, sentinel) {
			t.Fatal("conversation content entered telemetry")
		}
	}
	verifyReceipt(t, s, 8, 5, 2)
	attrs := attribute.NewSet(s.Attributes()...)
	for key, want := range map[attribute.Key]string{"gen_ai.operation.name": "chat", "gen_ai.system": "openai", "gen_ai.request.model": "requested-model", "gen_ai.response.model": "actual-model"} {
		if got, _ := attrs.Value(key); got.AsString() != want {
			t.Errorf("%s=%v, want %s", key, got, want)
		}
	}
	reasons, ok := attrs.Value("gen_ai.response.finish_reasons")
	if !ok || strings.Join(reasons.AsStringSlice(), ",") != "stop" {
		t.Fatal("missing stop receipt")
	}
	events := s.Events()
	if len(events) != 1 || events[0].Name != "gen_ai.first_token" || events[0].Time.Before(afterRole) || events[0].Time.After(firstText) {
		t.Fatal("first token must occur once between role and first content delivery")
	}
	ttft, tokens := observations(t, p, "lamp_gen_ai_ttft_ms")
	if ttft <= 0 || ttft > float64(firstText.Sub(s.StartTime()))/float64(time.Millisecond) || tokens["trace-agent/input"] != 8 || tokens["trace-agent/cached_input"] != 5 || tokens["trace-agent/output"] != 2 {
		t.Fatalf("TTFT=%v counters=%v", ttft, tokens)
	}
}

func TestNativeTraceUsesFirstAudioAndCountsCompletionOnce(t *testing.T) {
	p := memoryTelemetry(t)
	peer := phase5Peer(t, providers.RealtimeOptions{Mode: providers.Voice})
	peer.read("session.update")
	peer.emit(wireEvent{"type": "response.created", "response": wireEvent{"id": "r1"}})
	delta := wireEvent{"type": "response.output_audio.delta", "response_id": "r1", "item_id": "a1", "delta": "AQI="}
	peer.emit(delta)
	first := peer.receive(providers.AudioChunk)
	peer.emit(delta)
	if peer.receive(providers.AudioChunk).TTFA != nil {
		t.Fatal("late frame measured as first audio")
	}
	receipt := wireEvent{"type": "response.done", "response": wireEvent{"id": "r1", "status": "completed", "usage": wireEvent{"input_tokens": 10, "output_tokens": 5, "total_tokens": 15, "input_token_details": wireEvent{"cached_tokens": 3}}}}
	peer.emit(receipt)
	peer.emit(receipt)
	peer.emit(wireEvent{"type": "input_audio_buffer.speech_started", "item_id": "next"})
	peer.receive(providers.SpeechStart)
	spans := p.Recorder.Ended()
	if len(spans) != 1 || len(spans[0].Events()) != 1 || spans[0].Events()[0].Name != "gen_ai.first_token" {
		t.Fatal("expected one completed audio span and first-token marker")
	}
	verifyReceipt(t, spans[0], 10, 3, 5)
	ttfa, tokens := observations(t, p, "lamp_realtime_ttfa_ms")
	if first.TTFA == nil || *first.TTFA < 0 || ttfa != float64(*first.TTFA)/float64(time.Millisecond) || tokens["unknown/input"] != 10 {
		t.Fatalf("native audio timing=%v receipt=%v tokens=%v", ttfa, first.TTFA, tokens)
	}
}

func TestNonStreamingReceiptPrivacyAndHTTPError(t *testing.T) {
	p := memoryTelemetry(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/chat/completions":
			_, _ = io.WriteString(w, `{"model":"actual-chat","choices":[{"message":{"role":"assistant","content":"sensitive-response"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":4}}`)
		case "/v1/embeddings":
			_, _ = io.WriteString(w, `{"model":"actual-embedding","data":[{"index":0,"embedding":[1,2]}],"usage":{"prompt_tokens":9,"total_tokens":9}}`)
		default:
			http.Error(w, "sensitive-error", http.StatusTooManyRequests)
		}
	}))
	defer server.Close()
	cfg := endpoint(server.URL)
	client, err := openai.New(cfg, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Complete(t.Context(), textRequest()); err != nil {
		t.Fatal(err)
	}
	cfg.Protocol = "openai-embeddings"
	client, err = openai.New(cfg, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = client.Embed(t.Context(), []string{"sensitive-input"}); err != nil {
		t.Fatal(err)
	}
	cfg.BaseURL = server.URL + "/fail"
	client, err = openai.New(cfg, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = client.Embed(t.Context(), []string{"sensitive-input"}); err == nil {
		t.Fatal("expected HTTP error")
	}
	spans := p.Recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("span count %d", len(spans))
	}
	verifyReceipt(t, spans[0], 7, 0, 4)
	verifyReceipt(t, spans[1], 9, 0, 0)
	for _, span := range spans {
		if len(span.Events()) != 0 || strings.Contains(fmt.Sprint(span.Attributes(), span.Status()), "sensitive-") {
			t.Fatal("unexpected first token or raw content in non-streaming response")
		}
	}
	attrs := attribute.NewSet(spans[2].Attributes()...)
	if code, _ := attrs.Value("http.response.status_code"); code.AsInt64() != 429 {
		t.Fatal("missing error classification")
	}
}
