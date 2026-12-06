// Command lamp-guest-relay forwards a node's loopback-published Docker port
// to a single isolated guest socket. There is no selectable destination.
package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func main() {
	telemetry.InstallLogging()
	ctx, stop := lifecycle.ProcessContext()
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "egress" {
		closeAudit, err := telemetry.StartAudit("lamp-guest-relay")
		if err == nil {
			err = serveEgress(ctx)
			closeAudit()
		}
		if err != nil {
			slog.Error("guest relay stopped", "error", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 1 {
		slog.Error("unknown relay mode")
		os.Exit(1)
	}
	if err := serveTunnelRelay(ctx); err != nil {
		slog.Error("guest relay stopped", "error", err)
		os.Exit(1)
	}
}

func serveTunnelRelay(ctx context.Context) error {
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	l, err := net.Listen("tcp4", ":17381")
	if err != nil {
		return err
	}
	return lifecycle.ServeTunnels(ctx, l, window, 32, relay)

}

func relay(ctx context.Context, c net.Conn) {
	defer c.Close()
	d := net.Dialer{Timeout: 3 * time.Second}
	u, err := d.DialContext(ctx, "unix", "/run/lamp/guest.sock")
	if err != nil {
		return
	}
	defer u.Close()
	stop := context.AfterFunc(ctx, func() { u.Close(); c.Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(u, c)
		u.(*net.UnixConn).CloseWrite()
		close(done)
	}()
	_, _ = io.Copy(c, u)
	u.Close()
	c.Close()
	<-done
}
