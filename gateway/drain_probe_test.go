package gateway

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

// A liveness failure can make an orchestrator kill a node halfway through
// its step grace period. Keep liveness independent from readiness and admission.
func TestHTTPProbesWhileStepDrains(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var ready atomic.Bool
	ready.Store(true)
	draining, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	t.Cleanup(func() {
		close(release)
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("HTTP server did not exit after releasing the step")
		}
	})
	go func() {
		done <- serve(ctx, listener, Handler(Config{}, ready.Load), lifecycle.Options{Window: 20 * time.Millisecond, StopAdmission: func() { ready.Store(false) }, Drain: func(context.Context) error {
			close(draining)
			<-release
			return nil
		}})
	}()
	cancel()
	select {
	case <-draining:
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not begin")
	}
	client := http.Client{Timeout: 2 * time.Second}
	for path, want := range map[string]int{"/healthz": 200, "/readyz": 503, "/v1/system/Capabilities": 503} {
		res, err := client.Get("http://" + listener.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s = %d, want %d", path, res.StatusCode, want)
		}
	}
}
