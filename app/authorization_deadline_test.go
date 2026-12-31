package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestProjectionRejectsInvalidAuthorizationLifetime(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
		delay  time.Duration
	}{
		{name: "missing"},
		{name: "zero", values: []string{"0"}},
		{name: "negative", values: []string{"-10"}},
		{name: "duration overflow", values: []string{"9223372036854775807"}},
		{name: "repeated", values: []string{"250", "250"}},
		{name: "conflicting", values: []string{"unbounded", "250"}},
		{name: "spent during authorization round trip", values: []string{"20"}, delay: 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/agent-api/sessions/s" {
					http.NotFound(w, r)
					return
				}
				for _, value := range tc.values {
					w.Header().Add(api.AuthorizationTTLHeader, value)
				}
				if tc.delay > 0 {
					time.Sleep(tc.delay)
				}
				writeJSON(w, map[string]any{"id": "s", "viewer": api.SessionViewer{TenantID: "t", UserID: "u"}})
			}))
			defer gw.Close()
			bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer bff.Close()
			r := httptest.NewRequest(http.MethodGet, "/bff/v1/sessions/s/view", nil)
			r.Header.Set("Authorization", "Bearer user")
			w := httptest.NewRecorder()
			bff.ServeHTTP(w, r)
			if w.Code < 400 || w.Code >= 600 {
				t.Fatalf("authorization lifetime %v admitted view, status %d", tc.values, w.Code)
			}
		})
	}
}

const bufferedEvent = "authorized event held in the response buffer"

func streamWithOneEvent(t *testing.T, ttl string, wait time.Duration) *Server {
	t.Helper()
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agent-api/sessions/s":
			w.Header().Set(api.AuthorizationTTLHeader, "400")
			writeJSON(w, map[string]any{"id": "s", "viewer": api.SessionViewer{TenantID: "t", UserID: "u"}})
		case "/v1/agent-api/sessions/s/stream":
			if ttl != "" {
				w.Header().Set(api.AuthorizationTTLHeader, ttl)
			}
			if wait > 0 {
				time.Sleep(wait)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			data, _ := json.Marshal(map[string]any{"step": 1, "text": bufferedEvent})
			wire, _ := json.Marshal(neutralEvent{Seq: 1, Type: "agent.message.delta", Session: "s", Run: "r", Data: data})
			fmt.Fprintf(w, "id: 1\ndata: %s\n\n", wire)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(gw.Close)
	bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bff.Close() })
	return bff
}

func TestStreamRejectsWriterWithoutDeadlineSupport(t *testing.T) {
	bff := streamWithOneEvent(t, "unbounded", 0)
	r := httptest.NewRequest(http.MethodGet, "/bff/v1/sessions/s/stream", nil)
	r.Header.Set("Authorization", "Bearer user")
	w := httptest.NewRecorder()
	bff.ServeHTTP(w, r)
	body := w.Body.String()
	if strings.Contains(body, ": connected") || strings.Contains(body, "data: ") || strings.Contains(body, bufferedEvent) {
		t.Fatal("writer without a transport deadline received SSE bytes", body)
	}
}

type delayedEventWriter struct {
	http.ResponseWriter
	accepted *atomic.Bool
}

func (w delayedEventWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w delayedEventWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if n > 0 && bytes.Contains(b[:n], []byte(bufferedEvent)) && !w.accepted.Swap(true) {
		// HTTP/1 has accepted the small frame into its buffer. Return control
		// after expiry, exercising the server's implicit end-of-handler flush.
		time.Sleep(550 * time.Millisecond)
	}
	return n, err
}

func TestExpiredBufferedSSEFrameDoesNotReachClient(t *testing.T) {
	bff := streamWithOneEvent(t, "unbounded", 0)
	var accepted atomic.Bool
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bff.ServeHTTP(delayedEventWriter{w, &accepted}, r)
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+"/bff/v1/sessions/s/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer user")
	resp, err := host.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if !accepted.Load() || resp.StatusCode != 200 || err != nil && !errors.Is(err, io.ErrUnexpectedEOF) || !bytes.Contains(body, []byte(": connected")) || bytes.Contains(body, []byte("data: ")) || bytes.Contains(body, []byte(bufferedEvent)) {
		t.Fatalf("buffered=%t, received HTTP %d, %q, read error %v", accepted.Load(), resp.StatusCode, body, err)
	}
}

func TestStreamReauthorizationCannotExtendInitialDeadline(t *testing.T) {
	exerciseStreamDeadline(t, "400", "unbounded", "60000")
}

func TestStreamShorterReauthorizationTightensDeadline(t *testing.T) {
	exerciseStreamDeadline(t, "60000", "unbounded", "400")
}

func TestNeutralSessionStreamTightensProjectionDeadline(t *testing.T) {
	exerciseStreamDeadline(t, "60000", "200", "unbounded")
}

func TestNeutralSessionStreamRequiresFreshAttestation(t *testing.T) {
	for _, tc := range []struct {
		name string
		ttl  string
		wait time.Duration
	}{{"missing", "", 0}, {"spent during stream handshake", "20", 80 * time.Millisecond}} {
		t.Run(tc.name, func(t *testing.T) {
			bff := streamWithOneEvent(t, tc.ttl, tc.wait)
			host := httptest.NewServer(bff)
			defer host.Close()
			r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, host.URL+"/bff/v1/sessions/s/stream", nil)
			if err != nil {
				t.Fatal(err)
			}
			r.Header.Set("Authorization", "Bearer user")
			resp, err := host.Client().Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode < 400 || bytes.Contains(body, []byte(bufferedEvent)) || bytes.Contains(body, []byte(": connected")) {
				t.Fatalf("stream opened without a current subscription grant, HTTP %d %q, %v", resp.StatusCode, body, err)
			}
		})
	}
}

func exerciseStreamDeadline(t *testing.T, initialTTL, streamTTL, recheckTTL string) {
	t.Helper()
	const base = "/v1/agent-api/sessions/s"
	const privateTitle = "card resolved after access expired"
	var grants atomic.Int32
	upstreamCanceled := make(chan struct{})
	rpcStarted := make(chan struct{})
	rpcCanceled := make(chan struct{})
	testCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case base:
			if grants.Add(1) == 1 {
				w.Header().Set(api.AuthorizationTTLHeader, initialTTL)
			} else {
				w.Header().Set(api.AuthorizationTTLHeader, recheckTTL)
			}
			writeJSON(w, map[string]any{"id": "s", "app_id": "shop", "viewer": api.SessionViewer{TenantID: "app.shop", UserID: "room", AppID: "shop", ActorID: "alex", ActorType: "HUMAN"}})
		case base + "/stream":
			w.Header().Set(api.AuthorizationTTLHeader, streamTTL)
			w.Header().Set("Content-Type", "text/event-stream")
			wire, _ := json.Marshal(neutralEvent{Seq: 1, Type: "agent.message.delta", Session: "s", Run: "r", Data: json.RawMessage(`{"step":1,"text":"<lamp-card type='entity-detail' ref='case'/>"}`)})
			fmt.Fprintf(w, "id: 1\ndata: %s\n\n", wire)
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
			<-r.Context().Done()
			close(upstreamCanceled)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(gw.Close)
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(rpcStarted)
		select {
		case <-r.Context().Done():
			close(rpcCanceled)
		case <-time.After(1500 * time.Millisecond):
			writeJSON(w, map[string]string{"title": privateTitle})
		}
	}))
	t.Cleanup(business.Close)
	bff, err := Open(testCtx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir(), BusinessRPCURL: business.URL})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	// The resolver must already be in flight when the 200 ms grant expires.
	// This disposable journal tests projection visibility and cancellation.
	// Do not spend the grant waiting for the host disk to flush the skeleton.
	bff.store.local.NoSync = true
	bff.store.local.NoGrowSync = true
	t.Cleanup(func() { _ = bff.Close() })
	host := httptest.NewServer(bff)
	t.Cleanup(host.Close)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(testCtx, http.MethodGet, host.URL+"/bff/v1/sessions/s/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer session")
	resp, err := host.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	type reply struct {
		body []byte
		err  error
	}
	result := make(chan reply, 1)
	go func() {
		b, err := io.ReadAll(resp.Body)
		result <- reply{b, err}
	}()
	select {
	case <-rpcStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("card did not enter the resolver before expiry (HTTP %d, grant checks %d)", resp.StatusCode, grants.Load())
	}
	select {
	case got := <-result:
		body := string(got.body)
		if resp.StatusCode != 200 || got.err != nil && !errors.Is(got.err, io.ErrUnexpectedEOF) || !strings.Contains(body, "ui.slot.skeleton") || strings.Contains(body, "ui.slot.ready") || strings.Contains(body, privateTitle) {
			t.Fatalf("unexpected stream at authorization expiry: %d %s %v", resp.StatusCode, body, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream continued beyond the shortest granted lifetime")
	}
	if grants.Load() < 2 {
		t.Fatal("stream did not perform a second authorization check")
	}
	for name, closed := range map[string]<-chan struct{}{"gateway SSE": upstreamCanceled, "business resolver": rpcCanceled} {
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatalf("%s did not receive request cancellation", name)
		}
	}
	r := httptest.NewRequestWithContext(testCtx, http.MethodGet, "/bff/v1/sessions/s/view", nil)
	r.Header.Set("Authorization", "Bearer session")
	view := httptest.NewRecorder()
	bff.ServeHTTP(view, r)
	if view.Code != 200 || strings.Contains(view.Body.String(), "ui.slot.ready") || strings.Contains(view.Body.String(), privateTitle) {
		t.Fatal("expired card was committed to the authorized actor's view", view.Code, view.Body.String())
	}
}
