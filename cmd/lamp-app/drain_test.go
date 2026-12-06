package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestMissionRelayDrainPreservesCursor(t *testing.T) {
	for _, tc := range []struct {
		name, tail string
		retry      bool
	}{{"complete", "\n\n", true}, {"partial", "\n", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LAMP_DRAIN_WINDOW", "50ms")
			const frame = "id: 19\ndata: {}"
			gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
				io.WriteString(w, frame+tc.tail)
				_ = http.NewResponseController(w).Flush()
				<-r.Context().Done()
			}))
			defer gw.Close()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			bff, err := app.Open(ctx, app.Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer bff.Close()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- lifecycle.Serve(ctx, &http.Server{Handler: bff}, ln, lifecycle.Options{}) }()
			client := http.Client{Timeout: 3 * time.Second}
			defer client.CloseIdleConnections()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+ln.Addr().String()+"/bff/v1/mission-control/stream", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer fixture")
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			got := make([]byte, len(frame+tc.tail))
			if _, err := io.ReadFull(res.Body, got); err != nil || string(got) != frame+tc.tail {
				t.Fatal(string(got), err)
			}
			stop()
			rest, err := io.ReadAll(res.Body)
			if tc.retry {
				if err != nil || !strings.HasPrefix(string(rest), "retry: ") || strings.Contains(string(rest), "id:") {
					t.Fatalf("missing drain hint or changed cursor %q %v", rest, err)
				}
			} else if len(rest) != 0 {
				t.Fatalf("appended a drain frame to partial data: %q", rest)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
