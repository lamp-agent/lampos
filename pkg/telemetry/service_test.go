package telemetry

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServiceHealthScrapeIsLocalOnly(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	t.Setenv("LAMP_METRICS_LISTEN", "")
	stop, err := StartService(t.Context(), "lamp-gateway", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	RecordTokens(t.Context(), "dot-default", 12, 2, 3)
	h := WithLocalMetrics(http.NotFoundHandler())
	for _, tc := range []struct {
		host, remote, forwarded string
		want                    int
	}{
		{"127.0.0.1:8080", "127.0.0.1:1234", "", 200},
		{"[::1]:8080", "[::1]:1234", "", 200},
		{"localhost", "127.0.0.1:1234", "X-Forwarded-For", 404},
		{"localhost", "127.0.0.1:1234", "Forwarded", 404},
		{"public.example.test", "127.0.0.1:1234", "", 404},
		{"127.0.0.1", "192.0.2.1:1234", "", 404},
	} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Host, req.RemoteAddr = tc.host, tc.remote
		if tc.forwarded != "" {
			req.Header.Set(tc.forwarded, "192.0.2.1")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want || strings.Contains(w.Body.String(), "lamp_gen_ai_tokens_total") != (tc.want == 200) {
			t.Errorf("host %s, remote %s, forwarded %s returned %d", tc.host, tc.remote, tc.forwarded, w.Code)
		}
	}
}

func TestServiceListenerFailureReleasesProvider(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv("LAMP_METRICS_LISTEN", ln.Addr().String())
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "none")
	stop, err := StartService(t.Context(), "lamp-edge", Config{})
	if err != nil {
		t.Fatalf("disabled exporter opened a listener: %v", err)
	}
	stop()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	if stop, err := StartService(t.Context(), "lamp-edge", Config{}); err == nil {
		stop()
		t.Fatal("expected bind failure")
	}
	if Enabled() {
		t.Fatal("leaked provider after startup failure")
	}
}

func TestServiceFlushAfterCancellation(t *testing.T) {
	// No SDK batch interval should need to elapse before a short-lived service
	// can exit. The collector checks the actual serialized span and resource.
	received := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/traces" {
			t.Errorf("unexpected collector route %s %s", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		select {
		case received <- body:
		default:
			t.Error("duplicate span export")
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	t.Setenv("LAMP_METRICS_LISTEN", "")
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_COMPRESSION", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stop, err := StartService(ctx, "lamp-runtime", Config{Exporter: "otlp_http"})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	_, span := Start(ctx, "runtime.shutdown_test")
	End(span, nil)
	cancel()
	stop()
	select {
	case payload := <-received:
		if !bytes.Contains(payload, []byte("lamp-runtime")) || !bytes.Contains(payload, []byte("runtime.shutdown_test")) {
			t.Fatal("collector missing service or span")
		}
	default:
		t.Fatal("shutdown lost the buffered span")
	}
}
