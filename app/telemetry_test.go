package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

func TestBFFTraceCoversProxyStreamAndAsyncHydration(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	provider, err := telemetry.Init(t.Context(), "lamp-app", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ctx, root := telemetry.Start(ctx, "browser")
	defer root.End()

	const base = "/v1/agent-api/sessions/session"
	const secret = "private-content-802"
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parent := trace.SpanContextFromContext(telemetry.Extract(r.Context(), r.Header))
		if !parent.IsValid() || parent.TraceID() != root.SpanContext().TraceID() || parent.SpanID() == root.SpanContext().SpanID() {
			t.Errorf("missing BFF parent for %s", r.URL.Path)
		}
		w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
		switch r.URL.Path {
		case base + "/prewarm":
			w.WriteHeader(http.StatusNoContent)
		case base + "/messages":
			w.WriteHeader(http.StatusAccepted)
		case base:
			writeJSON(w, map[string]any{"id": "session", "viewer": map[string]string{"tenant_id": "tenant", "user_id": "viewer"}})
		case base + "/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			tag := `<lamp-file id="report" format="pdf" title="` + secret + `" />`
			data, _ := json.Marshal(map[string]any{"seq_no": 1, "session_id": "session", "run_id": "run",
				"type": "agent.message.delta", "data": map[string]any{"step": 1, "text": tag}})
			fmt.Fprintf(w, "id: 1\nevent: agent.message.delta\ndata: %s\n\n", data)
		case base + "/artifacts/report":
			writeJSON(w, map[string]any{"artifact_id": "report", "mime_type": "application/pdf", "size_bytes": 12})
		default:
			t.Errorf("unexpected gateway path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer gateway.Close()
	server, err := Open(ctx, Config{GatewayURL: gateway.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	bff := httptest.NewServer(server)
	defer bff.Close()
	request := func(method, path, body string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, bff.URL+"/bff/v1/sessions/session/"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		telemetry.Inject(ctx, req.Header)
		req.Header.Set("Authorization", "Bearer "+secret)
		res, err := bff.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status {
			t.Fatalf("BFF %s returned %d, read error %v", path, res.StatusCode, err)
		}
		return string(data)
	}
	request("POST", "prewarm", `{"draft_text":"`+secret+`","client_timestamp_ms":12}`, http.StatusNoContent)
	request("POST", "messages", `{"text":"`+secret+`"}`, http.StatusAccepted)
	view := request("GET", "stream", "", http.StatusOK)
	if !strings.Contains(view, "ui.slot.ready") || !strings.Contains(view, `"component_type":"pdf"`) {
		t.Fatal("stream did not hydrate the PDF")
	}
	var hydrationParent trace.SpanID
	requests := map[trace.SpanID]bool{}
	for _, span := range provider.Recorder.Ended() {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() || strings.Contains(fmt.Sprint(span.Name(), span.Attributes(), span.Events()), secret) {
			t.Fatalf("trace continuity or privacy violation in %s", span.Name())
		}
		switch span.Name() {
		case "bff.request":
			if span.Parent().SpanID() != root.SpanContext().SpanID() {
				t.Fatal("BFF ignored the incoming parent")
			}
			requests[span.SpanContext().SpanID()] = true
		case "bff.tag_enricher":
			hydrationParent = span.Parent().SpanID()
		}
	}
	if len(requests) != 3 || !requests[hydrationParent] {
		t.Fatal("missing BFF requests or detached async hydration")
	}
}
