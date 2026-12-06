package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

func TestToolTraceRejectsEmbeddedMedia(t *testing.T) {
	const encoded = "aW50ZXJuYWwtZmlsZQ=="
	cases := []struct{ name, body string }{
		{"mcp_test_image", `{"content":[{"type":"text","text":"safe"},{"type":"image","data":"aW50ZXJuYWwtZmlsZQ==","mimeType":"image/png"}]}`},
		{"mcp_test_audio", `{"content":[{"type":"audio","d\u0061ta":"aW50ZXJuYWwtZmlsZQ==","mimeType":"audio/wav"}]}`},
		{"mcp_test_resource", `{"structuredContent":{"resource":{"blob":"aW50ZXJuYWwtZmlsZQ=="}}}`},
		{"edge_read_file", `{"content_base64":"aW50ZXJuYWwtZmlsZQ==","truncated":false}`},
		{"read_artifact", `{"data":{"bodyBase64":"aW50ZXJuYWwtZmlsZQ=="}}`},
		{"mcp_test_text", `{"content":[{"type":"text","text":"{\"blob\":\"aW50ZXJuYWwtZmlsZQ==\"}"}]}`},
	}
	for _, mode := range []string{"REDACTED_SAMPLED", "FULL_DEV"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
			t.Setenv("LAMP_CONTENT_CAPTURE_MODE", mode)
			t.Setenv("LAMP_CONTENT_SAMPLE_RATIO", "1")
			p, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Shutdown(context.Background())
			for _, tc := range cases {
				if !json.Valid([]byte(tc.body)) {
					t.Fatalf("invalid fixture for %s", tc.name)
				}
				_, span := startTool(t.Context(), harness.Session{}, providers.ToolCall{Name: tc.name, Arguments: tc.body})
				toolOutput(span, tc.name, json.RawMessage(tc.body))
				telemetry.End(span, nil)
			}
			_, span := startTool(t.Context(), harness.Session{}, providers.ToolCall{Name: "inspect", Arguments: `{"query":"visible"}`})
			toolOutput(span, "inspect", json.RawMessage(`{"text":"normal result","data":{"count":1}}`))
			telemetry.End(span, nil)
			spans := p.Recorder.Ended()
			if len(spans) != len(cases)+1 {
				t.Fatal("missing tool spans")
			}
			for i, span := range spans {
				got := fmt.Sprint(span.Attributes())
				if i == len(cases) {
					if !strings.Contains(got, "normal result") || !strings.Contains(got, "visible") {
						t.Error("ordinary tool capture unavailable")
					}
					continue
				}
				if strings.Contains(got, encoded) || strings.Contains(got, "gen_ai.tool.call.") ||
					!strings.Contains(got, "lamp.tool.input_bytes") || !strings.Contains(got, "lamp.tool.output_bytes") {
					t.Errorf("%s exposed media or lost byte counts", cases[i].name)
				}
			}
		})
	}
}
