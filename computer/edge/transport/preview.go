package transport

import (
	"context"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

// PreviewDialer verifies the device, mount, owner, signed expiry, and local
// port allowlist before opening a connection.
type PreviewDialer func(context.Context, edge.PreviewStream) (net.Conn, error)

// GenerationHeader binds preview passports to this authenticated upgrade.
const GenerationHeader = "X-Lamp-Edge-Generation"

func DialLocalPreview(ctx context.Context, port int, until time.Time) (net.Conn, error) {
	if !api.ValidPreviewPort(port) || !until.After(time.Now()) {
		return nil, api.ErrForbidden
	}
	d := net.Dialer{Timeout: 3 * time.Second, Deadline: until}
	c, err := d.DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	if err := c.SetDeadline(until); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// OpenPreview opens one new stream and waits for the authenticated device to
// acknowledge its loopback connection before releasing any application bytes.
func (c *Channel) OpenPreview(ctx context.Context, q edge.PreviewStream) (net.Conn, error) {
	if q.Validate() != nil || q.Passport == "" || len(q.Passport) > 16<<10 {
		return nil, api.ErrForbidden
	}
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.Done():
		return nil, ErrDisconnected
	}
	s, err := c.mux.OpenStream()
	if err != nil {
		<-c.slots
		return nil, ErrDisconnected
	}
	conn := &previewConn{Conn: s}
	closeStream := sync.OnceValue(func() error {
		_ = s.SetDeadline(time.Now())
		err := s.Close()
		<-c.slots
		return err
	})
	stop := context.AfterFunc(ctx, func() { closeStream() })
	conn.close = func() error { stop(); return closeStream() }
	_ = s.SetDeadline(time.Now().Add(streamTimeout))
	err = writeFrame(s, streamRequest{Preview: &q}, 32<<10)
	if err == nil {
		var ack reply
		err = readFrame(s, &ack, 1024)
		if err == nil && ack.Code != "" {
			err = decodeError(ack.Code)
		} else if err == nil && ack.Result == nil {
			err = api.ErrInvalid
		}
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	_ = s.SetDeadline(deadline)
	return conn, nil
}

type previewConn struct {
	net.Conn
	close func() error
}

func (c *previewConn) Close() error { return c.close() }

func servePreview(ctx context.Context, s *yamux.Stream, q edge.PreviewStream, dial PreviewDialer) {
	if dial == nil || q.Validate() != nil || q.Passport == "" || len(q.Passport) > 16<<10 {
		_ = writeFrame(s, reply{Code: "forbidden"}, 1024)
		return
	}
	conn, err := dial(ctx, q)
	if err != nil {
		_ = writeFrame(s, reply{Code: encodeError(err)}, 1024)
		return
	}
	defer conn.Close()
	if writeFrame(s, reply{Result: &Response{}}, 1024) != nil {
		return
	}
	_ = s.SetDeadline(time.Time{})
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(conn, s); done <- struct{}{} }()
	go func() { _, _ = io.Copy(s, conn); done <- struct{}{} }()
	n := 2
	select {
	case <-ctx.Done():
	case <-done:
		n--
	}
	_ = s.SetDeadline(time.Now())
	_ = conn.Close()
	for range n {
		<-done
	}
}
