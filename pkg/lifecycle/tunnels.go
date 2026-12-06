package lifecycle

import (
	"context"
	"errors"
	"net"
	"time"
)

// ServeTunnels stops accepting TCP connections on signal, then cancels active
// relays across the drain window. The handler owns its upstream connection.
func ServeTunnels(signal context.Context, listener net.Listener, window time.Duration, limit int, handler func(context.Context, net.Conn)) error {
	defer listener.Close()
	if window <= 0 || limit <= 0 || handler == nil {
		return errors.New("invalid tunnel service configuration")
	}
	g := gate{empty: make(chan struct{})}
	stop := context.AfterFunc(signal, func() { _ = listener.Close() })
	defer stop()
	base := context.WithoutCancel(signal)
	var serveErr error
	for {
		c, err := listener.Accept()
		if err != nil {
			if signal.Err() == nil {
				serveErr = err
				window = 0
			}
			break
		}
		g.Lock()
		if g.n >= limit || signal.Err() != nil {
			g.Unlock()
			_ = c.Close()
			continue
		}
		ctx, req, group := g.trackLocked(base)
		g.Unlock()
		go func() {
			defer g.finish(group, req)
			defer c.Close()
			// Also wake a handler blocked on a socket read when its batch retires.
			stop := context.AfterFunc(ctx, func() { _ = c.Close() })
			defer stop()
			handler(ctx, c)
		}()
	}
	<-g.begin(window, nil)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	select {
	case <-g.empty:
		return serveErr
	case <-deadline.C:
		return errors.Join(serveErr, errors.New("timed out draining active tunnels"))
	}
}
