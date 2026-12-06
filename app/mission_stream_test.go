package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const missionStreamPath = "/bff/v1/mission-control/stream?agent_id=review"

func newMissionStreamProxy(t *testing.T, upstream http.Handler, wrap func(http.ResponseWriter) http.ResponseWriter) *httptest.Server {
	t.Helper()
	gw := httptest.NewServer(upstream)
	t.Cleanup(gw.Close)
	bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bff.Close() })
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wrap != nil {
			w = wrap(w)
		}
		bff.ServeHTTP(w, r)
	}))
	t.Cleanup(host.Close)
	return host
}

func getMissionStream(t *testing.T, host *httptest.Server) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+missionStreamPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer viewer")
	req.Header.Set("Last-Event-ID", "7")
	req.Header.Set(api.AuthorizationTTLHeader, "unbounded")
	resp, err := host.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestMissionProxyPreservesSSEUntilGatewayDeadline(t *testing.T) {
	const authorized = ": keepalive\r\n\r\nid: 8\r\nevent: mission.snapshot\r\ndata: {\r\ndata:  \"label\": \"工作\"}\r\n\r\n"
	const late = "id: 9\nevent: mission.snapshot\ndata: private late event\n\n"
	canceled := make(chan struct{})
	host := newMissionStreamProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agent-api/mission-control/stream" || r.URL.Query().Get("agent_id") != "review" || r.Header.Get("Authorization") != "Bearer viewer" || r.Header.Get("Last-Event-ID") != "7" {
			t.Error("mission-control request lost its viewer, filters or resume cursor")
		}
		if len(r.Header.Values(api.AuthorizationTTLHeader)) != 0 {
			t.Error("proxy forwarded caller-supplied lifetime")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set(api.AuthorizationTTLHeader, "250")
		io.WriteString(w, authorized)
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-time.After(1500 * time.Millisecond):
		}
		io.WriteString(w, late)
	}), nil)
	resp := getMissionStream(t, host)
	body, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || err != nil && !errors.Is(err, io.ErrUnexpectedEOF) || string(body) != authorized {
		t.Fatalf("unexpected mission SSE bytes (HTTP %d): %q, %v", resp.StatusCode, body, err)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("gateway subscription continued after initial authorization expired")
	}
}

func TestMissionProxyRejectsInvalidLifetime(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
		delay  time.Duration
	}{
		{name: "missing"}, {name: "invalid", values: []string{"forever"}},
		{name: "expired", values: []string{"0"}}, {name: "repeated", values: []string{"250", "unbounded"}},
		{name: "expires in transit", values: []string{"20"}, delay: 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := newMissionStreamProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for _, value := range tc.values {
					w.Header().Add(api.AuthorizationTTLHeader, value)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.delay > 0 {
					time.Sleep(tc.delay)
				}
				io.WriteString(w, "event: mission.snapshot\ndata: private snapshot\n\n")
			}), nil)
			resp := getMissionStream(t, host)
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode < 400 || strings.Contains(string(body), "private snapshot") {
				t.Fatalf("invalid authority returned HTTP %d %q, %v", resp.StatusCode, body, err)
			}
		})
	}
}

func TestMissionProxyDropsBufferedFrameAtExpiry(t *testing.T) {
	const early = ": gateway connected\n\n"
	clientRead := make(chan struct{})
	var accepted atomic.Bool
	host := newMissionStreamProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set(api.AuthorizationTTLHeader, "400")
		io.WriteString(w, early)
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-clientRead:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, "id: 9\nevent: mission.snapshot\ndata: "+bufferedEvent+"\n\n")
	}), func(w http.ResponseWriter) http.ResponseWriter {
		return delayedEventWriter{w, &accepted}
	})
	resp := getMissionStream(t, host)
	first := make([]byte, len(early))
	if _, err := io.ReadFull(resp.Body, first); err != nil || string(first) != early {
		t.Fatal("gateway comment did not reach client before next frame", string(first), err)
	}
	close(clientRead)
	body, err := io.ReadAll(resp.Body)
	if !accepted.Load() || err != nil && !errors.Is(err, io.ErrUnexpectedEOF) || len(bytes.TrimSpace(body)) != 0 {
		t.Fatalf("buffered=%t, received late bytes %q, read error %v", accepted.Load(), body, err)
	}
}
