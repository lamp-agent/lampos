package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestMCPHTTPRejectsUnmatchedSSE(t *testing.T) {
	h := mcpHTTP{}
	_, err := h.events(context.Background(), strings.NewReader("data: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}\n\n"), json.RawMessage("1"), "")
	if err == nil {
		t.Fatal("accepted mismatched response")
	}
}

func TestMCPHTTPResumesSSEWithoutRepeatingToolCall(t *testing.T) {
	const interopTraceParent = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"
	const interopTraceState = "fixture=interop"
	var post, resume atomic.Int32
	var postedAt atomic.Pointer[time.Time]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer user-token" || r.Header.Get("MCP-Session-Id") != "session-A" {
			t.Error("lost session credentials")
		}
		if r.Header.Get("Traceparent") != interopTraceParent || r.Header.Get("Tracestate") != interopTraceState || r.Header.Get("Baggage") != "" {
			t.Error("stream resumption lost or leaked trace metadata")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.Method {
		case http.MethodPost:
			post.Add(1)
			now := time.Now() // Keep the monotonic reading across HTTP handlers.
			postedAt.Store(&now)
			fmt.Fprint(w, "\ufeffid: start\rdata:\r\rretry: 20\r\n\r\nid: partial\ndata: incomplete")
		case http.MethodGet:
			resume.Add(1)
			if r.Header.Get("Last-Event-ID") != "start" || r.Header.Get("Accept") != "text/event-stream" {
				t.Error("wrong resume cursor or media type")
			}
			if start := postedAt.Load(); start == nil || time.Since(*start) < 20*time.Millisecond {
				t.Error("resumed before the requested retry delay")
			}
			fmt.Fprint(w, "\ufeffdata: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"done\":true}}\r\r")
		default:
			t.Errorf("unexpected HTTP method %q", r.Method)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ctx = telemetry.Extract(ctx, http.Header{"Traceparent": {interopTraceParent}, "Tracestate": {interopTraceState}, "Baggage": {"private=local"}})
	h := mcpHTTP{url: server.URL, token: "user-token", sessionID: "session-A", client: server.Client()}
	result, err := h.Exchange(ctx, mcp.Message{JSONRPC: "2.0", ID: json.RawMessage("7"), Method: "tools/call"})
	if err != nil || string(result) != `{"done":true}` || post.Load() != 1 || resume.Load() != 1 {
		t.Fatalf("result=%s post=%d resume=%d err=%v", result, post.Load(), resume.Load(), err)
	}
}

func TestMCPHTTPStopsWhileWaitingToResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	h := mcpHTTP{}
	_, err := h.events(ctx, strings.NewReader("id: pending\ndata:\nretry: 600000\n\n"), json.RawMessage("1"), "")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for the cursor should honor the caller's deadline: %v", err)
	}
}

func TestMCPHTTPStopsOnCancelledContext(t *testing.T) {
	started := make(chan struct{})
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fmt.Fprint(w, ": open\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
		close(done)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	h := mcpHTTP{url: server.URL, client: server.Client()}
	result := make(chan error, 1)
	go func() {
		_, err := h.Exchange(ctx, mcp.Message{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "tools/list"})
		result <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request timed out")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream stuck")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("server never observed cancel")
	}
}
