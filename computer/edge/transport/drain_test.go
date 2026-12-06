package transport

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func TestGatewayDrainSendsYamuxGoAwayAndRestart(t *testing.T) {
	t.Setenv("LAMP_DRAIN_WINDOW", "80ms")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	signal, stop := context.WithCancel(ctx)
	defer stop()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	ready := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ch, err := Accept(w, r)
		if err != nil {
			t.Error(err)
			return
		}
		defer ch.Close()
		close(ready)
		<-r.Context().Done()
	})}
	go func() { done <- lifecycle.Serve(signal, srv, ln, lifecycle.Options{}) }()
	ws, _, err := websocket.Dial(ctx, "ws://"+ln.Addr().String(), &websocket.DialOptions{Subprotocols: []string{protocol}})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	typ, frame, err := ws.Read(ctx)
	// yamux v0 header carries message type GOAWAY (3) and no payload.
	if err != nil || typ != websocket.MessageBinary || len(frame) != 12 || frame[0] != 0 || frame[1] != 3 {
		t.Fatalf("missing GOAWAY: %v %x %v", typ, frame, err)
	}
	_, _, err = ws.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusServiceRestart {
		t.Fatalf("expected service restart, got %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
