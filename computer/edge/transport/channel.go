package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const (
	protocol      = "lamp.edge.read.v1"
	maxStreams    = 32
	streamTimeout = 20 * time.Second
)

func muxConfig() *yamux.Config {
	c := yamux.DefaultConfig()
	c.AcceptBacklog = maxStreams
	c.MaxStreamWindowSize = 256 << 10
	c.KeepAliveInterval = 10 * time.Second
	c.ConnectionWriteTimeout = 5 * time.Second
	c.StreamOpenTimeout = 5 * time.Second
	c.StreamCloseTimeout = 5 * time.Second
	c.LogOutput = io.Discard
	return c
}

// Channel represents one already-authenticated device connection. Its owner
// must close it on revocation, replacement, or failure to refresh presence.
type Channel struct {
	mux   *yamux.Session
	close func() error
	slots chan struct{}
}

// Accept upgrades a native device after the caller has verified its signed
// challenge. A browser cannot attach itself to the device endpoint.
func Accept(w http.ResponseWriter, r *http.Request) (*Channel, error) {
	if r.Method != http.MethodGet || r.Header.Get("Origin") != "" || !slices.Contains(r.Header.Values("Sec-WebSocket-Protocol"), protocol) {
		http.Error(w, "invalid edge connection", http.StatusBadRequest)
		return nil, api.ErrInvalid
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return nil, err
	}
	// Keep the transport alive long enough to transmit GOAWAY and the
	// WebSocket service-restart status before closing its underlying socket.
	// The request cancellation hook below also handles revocation.
	conn := websocket.NetConn(context.WithoutCancel(r.Context()), ws, websocket.MessageBinary)
	ws.SetReadLimit(responseLimit)
	s, err := yamux.Client(conn, muxConfig())
	if err != nil {
		ws.CloseNow()
		return nil, err
	}
	ctx := r.Context()
	c := &Channel{mux: s, slots: make(chan struct{}, maxStreams)}
	c.close = sync.OnceValue(func() error {
		if errors.Is(context.Cause(ctx), lifecycle.ErrDraining) {
			_ = s.GoAway()
			_ = ws.Close(websocket.StatusServiceRestart, "lamp gateway draining")
		} else {
			_ = ws.CloseNow()
		}
		return s.Close()
	})
	context.AfterFunc(ctx, func() { _ = c.Close() })
	// The device only answers gateway-opened streams. A device initiating
	// its own RPC would be a protocol violation.
	go func() {
		if _, err := s.AcceptStream(); err == nil {
			c.Close()
		}
	}()
	return c, nil
}

func (c *Channel) Done() <-chan struct{} { return c.mux.CloseChan() }
func (c *Channel) Close() error {
	return c.close()
}

func operationTimeout(q Request) time.Duration {
	if q.Operation == edge.Exec {
		return 5*time.Minute + streamTimeout
	}
	return streamTimeout
}

// Call performs one scoped operation. A reconnect never transfers pending
// stream bytes into the next device generation.
func (c *Channel) Call(ctx context.Context, q Request) (_ Response, err error) {
	var zero Response
	if !validRequest(q) {
		return zero, api.ErrInvalid
	}
	ctx, span := telemetry.Start(ctx, "edge.rpc")
	defer func() { telemetry.End(span, err) }()
	ctx, cancel := context.WithTimeout(ctx, operationTimeout(q))
	defer cancel()
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-c.Done():
		return zero, ErrDisconnected
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	stream, err := c.mux.OpenStream()
	if err != nil {
		return zero, ErrDisconnected
	}
	defer stream.Close()
	deadline, _ := ctx.Deadline()
	stream.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { stream.SetDeadline(time.Now()) })
	defer stop()
	var out reply
	parent, state := telemetry.Serialize(ctx)
	frame := streamRequest{Request: q, TraceParent: parent, TraceState: state}
	if err = writeFrame(stream, frame, requestLimit); err == nil {
		err = readFrame(stream, &out, responseLimit)
	}
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return zero, context.DeadlineExceeded
		}
		if errors.Is(err, api.ErrInvalid) {
			return zero, api.ErrInvalid
		}
		return zero, ErrDisconnected
	}
	if out.Result == nil && out.Code != "" {
		return zero, decodeError(out.Code)
	}
	if out.Result == nil || out.Code != "" || out.Result.Validate(q.Operation) != nil {
		return zero, api.ErrInvalid
	}
	return *out.Result, nil
}
