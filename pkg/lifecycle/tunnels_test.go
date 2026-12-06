package lifecycle

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestTunnelProcessStopsAdmissionBeforeDraining(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	signal, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	cause := make(chan error, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- ServeTunnels(signal, l, 40*time.Millisecond, 1, func(ctx context.Context, conn net.Conn) {
			close(entered)
			var b [1]byte
			_, _ = conn.Read(b[:])
			cause <- context.Cause(ctx)
		})
	}()
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	<-entered
	extra, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	_ = extra.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err = extra.Read(b[:]); err == nil {
		t.Fatal("second tunnel admitted")
	}
	cancel()
	if err := <-cause; err != ErrDraining {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}
