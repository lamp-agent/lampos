package outbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

func TestOutboxRetryRotatedSigningKeyAndStableEvent(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	provider, err := telemetry.Init(t.Context(), "lamp-scheduler", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())
	ctx, origin := telemetry.Start(t.Context(), "run.commit")
	parent, state := telemetry.Serialize(ctx)
	origin.End()
	q := &Memory{}
	e := wire.Event{ID: "stable-event", AppID: "alpha", Payload: []byte(`{"text":"reply"}`), TraceParent: parent, TraceState: state}
	firstKey, nextKey := []byte("first-key"), []byte("rotated-key")
	var attempts atomic.Int32
	bodies := make(chan []byte, 2)
	parents := make(chan trace.SpanContext, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		key := firstKey
		if n == 2 {
			key = nextKey
		}
		mac := hmac.New(sha256.New, key)
		mac.Write(b)
		if r.Header.Get("X-Lamp-Event-ID") != e.ID || r.Header.Get("X-Lamp-Signature-256") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			t.Error("delivery ID or signature mismatch")
		}
		if r.Header.Get("Baggage") != "" || bytes.Contains(b, []byte(parent)) {
			t.Error("internal propagation metadata leaked into webhook")
		}
		parents <- trace.SpanContextFromContext(telemetry.Extract(r.Context(), r.Header))
		bodies <- b
		if n == 1 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	q.Enqueue(server.URL, e)
	signingKey := firstKey
	worker, err := New(q, func(context.Context, string) (string, []byte, bool, error) { return server.URL, signingKey, true, nil }, server.Client(), Config{InitialBackoff: time.Hour, MaxBackoff: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := func(want int) {
		t.Helper()
		headers := http.Header{"Baggage": {"private=local"}}
		n, err := worker.Once(telemetry.Extract(t.Context(), headers))
		if err != nil || n != want {
			t.Fatalf("claimed %d events; want %d: %v", n, want, err)
		}
	}
	dispatch(1)
	received := <-bodies
	before := time.Now()
	row := q.rows[e.ID]
	if row.state != Pending || row.Attempt != 1 || row.available.Sub(before) < 29*time.Minute || row.available.Sub(before) > time.Hour {
		t.Fatal("first attempt has no bounded retry backoff", row)
	}
	dispatch(0)
	row.available = before
	signingKey = nextKey
	dispatch(1)
	if !bytes.Equal(received, <-bodies) {
		t.Fatal("retry changed event body")
	}
	dispatch(0)
	for _, span := range provider.Recorder.Ended() {
		if span.Name() != "outbox.deliver" {
			continue
		}
		if span.Parent().SpanID() != origin.SpanContext().SpanID() || span.SpanContext().TraceID() != origin.SpanContext().TraceID() {
			t.Error("retry did not inherit the committed event's trace")
		}
		select {
		case upstream := <-parents:
			if upstream.SpanID() != span.SpanContext().SpanID() || upstream.TraceID() != span.SpanContext().TraceID() {
				t.Error("webhook parent differs from the delivery attempt")
			}
		default:
			t.Fatal("unexpected extra delivery span")
		}
	}
	if len(parents) != 0 {
		t.Fatal("missing delivery attempt spans")
	}
	scrape := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(scrape, httptest.NewRequest("GET", "/metrics", nil))
	for _, status := range []string{Pending, Delivered} {
		if !strings.Contains(scrape.Body.String(), `lamp_outbox_deliveries_total{status="`+status+`"} 1`) {
			t.Errorf("missing the single %s delivery attempt", status)
		}
	}
}

func TestWebhookTransportCannotReinjectBaggage(t *testing.T) {
	const parent = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Traceparent") != parent || r.Header.Get("Tracestate") != "fixture=webhook" || r.Header.Get("Baggage") != "" {
			t.Error("instrumented client lost trace context or reintroduced baggage")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := server.Client()
	client.Transport = telemetry.Transport(client.Transport)
	q := &Memory{}
	q.Enqueue(server.URL, wire.Event{ID: "trace", AppID: "alpha", Payload: []byte("{}"), TraceParent: parent, TraceState: "fixture=webhook"})
	worker, err := New(q, func(context.Context, string) (string, []byte, bool, error) {
		return server.URL, []byte("fixture"), true, nil
	}, client, Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := telemetry.Extract(t.Context(), http.Header{"Baggage": {"internal=private"}})
	if n, err := worker.Once(ctx); err != nil || n != 1 || len(q.rows) != 0 {
		t.Fatalf("instrumented webhook delivery: %d claims, %v", n, err)
	}
}

func TestOutboxRedirectAndChangedDestination(t *testing.T) {
	var escaped atomic.Bool
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { escaped.Store(true); w.WriteHeader(200) }))
	defer second.Close()
	var requests atomic.Int32
	original := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, second.URL, http.StatusTemporaryRedirect)
	}))
	defer original.Close()
	q := &Memory{}
	worker, err := New(q, func(_ context.Context, id string) (string, []byte, bool, error) {
		switch id {
		case "changed":
			return second.URL, []byte("key"), true, nil
		case "disabled":
			return original.URL, []byte("key"), false, nil
		case "registry-down":
			return "", nil, false, errors.New("offline")
		}
		return original.URL, []byte("key"), true, nil
	}, original.Client(), Config{MaxAttempts: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"redirect", "changed", "disabled", "registry-down"} {
		q.Enqueue(original.URL, wire.Event{ID: id, AppID: id, Payload: []byte("{}")})
	}
	n, err := worker.Once(t.Context())
	if n != 4 || err != nil {
		t.Fatal(n, err)
	}
	if escaped.Load() || requests.Load() != 1 {
		t.Fatal("webhook escaped its registered single endpoint")
	}
	for id, r := range q.rows {
		if r.state != DeadLetter || r.Attempt != 1 {
			t.Fatal("missing dead letter", id, r)
		}
	}
}
