package mediagen

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

func TestVideoTelemetryKeepsJobAndContentPrivate(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "media-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"id":"sensitive-job","status":"pending"}`)
	}))
	defer server.Close()
	provider := fixtureProvider(t, server, "async-video")
	id, err := provider.SubmitVideoJob(t.Context(), Request{Prompt: "sensitive-prompt", OperationID: "sensitive-key"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = provider.GetVideoJobStatus(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	spans := p.Recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("expected submit and poll, got %d", len(spans))
	}
	for i, s := range spans {
		attrs := attribute.NewSet(s.Attributes()...)
		kind, _ := attrs.Value("lamp.media.operation")
		op, _ := attrs.Value("gen_ai.operation.name")
		if kind.AsString() != []string{"video", "video_poll"}[i] || op.AsString() != "generate_media" || strings.Contains(fmt.Sprint(s.Name(), s.Attributes(), s.Events()), "sensitive-") {
			t.Fatal("media span leaked content or used an incorrect operation")
		}
	}
}
