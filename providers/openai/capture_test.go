package openai_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
	"go.opentelemetry.io/otel/attribute"
)

func TestRedactedCompletionAndStreamCapture(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "model-test", telemetry.Config{ContentCaptureMode: "REDACTED_SAMPLED", ContentSampleRatio: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	q := providers.ChatRequest{Messages: []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: "private-system"}}},
		{Role: api.User, Parts: []providers.Part{{Text: "question sk-abcdefghijklm"}}},
		{Role: api.Tool, ToolCallID: "x", Parts: []providers.Part{{Text: "private-tool"}}},
	}}
	var oversized strings.Builder
	for row := 0; oversized.Len() < telemetry.MaxContentBytes; row++ {
		fmt.Fprintf(&oversized, "measurement %d\n", row)
	}
	for _, tt := range []struct {
		name        string
		first       string
		finish      string
		wantCapture bool
	}{
		{"completion", "", "stop", true},
		{"stream", "answer sk-abcd", "stop", true},
		{"oversized", oversized.String(), "stop", false},
		{"truncated", "partial", "length", false},
		{"interrupted", "partial", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.name == "completion" {
					_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"answer sk-abcdefghijklm"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"prompt_tokens_details":{"cached_tokens":5},"completion_tokens":2}}`)
					return
				}
				fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", tt.first)
				if tt.finish != "" {
					fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"efghijklm\"},\"finish_reason\":%q}]}\n\ndata: [DONE]\n\n", tt.finish)
				}
			}))
			defer server.Close()
			client, err := openai.New(endpoint(server.URL), server.Client(), nil)
			if err != nil {
				t.Fatal(err)
			}
			before := len(p.Recorder.Ended())
			if tt.name == "completion" {
				_, err = client.Complete(t.Context(), q)
			} else {
				err = client.Stream(t.Context(), q, func(providers.ChatDelta) error { return nil })
			}
			if (err != nil) != (tt.finish == "") {
				t.Fatalf("unexpected response error %v", err)
			}
			spans := p.Recorder.Ended()[before:]
			if len(spans) != 1 || spans[0].Name() != "chat" {
				t.Fatal("missing chat observation")
			}
			attrs := attribute.NewSet(spans[0].Attributes()...)
			in, _ := attrs.Value("gen_ai.input.messages")
			out, ok := attrs.Value("gen_ai.output.messages")
			if !strings.Contains(in.AsString(), "question") || ok != tt.wantCapture || ok && !strings.Contains(out.AsString(), "answer") {
				t.Fatal("unexpected capture for completion or stream")
			}
			for _, secret := range []string{"private-", "sk-abcd", "efghijklm"} {
				if strings.Contains(fmt.Sprint(spans[0].Attributes()), secret) {
					t.Fatal("private or split content left in a chat observation")
				}
			}
			if tt.name == "completion" {
				if value, _ := attrs.Value("lamp.context.cached_prompt_tokens"); value.AsInt64() != 5 {
					t.Fatal("incorrect cached token count")
				}
			}
		})
	}
}
