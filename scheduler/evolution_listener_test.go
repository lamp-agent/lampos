package scheduler

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

func TestObserveEvolutionCancelDuringSetup(t *testing.T) {
	for _, phase := range []string{"ssl", "startup", "listen"} {
		t.Run(phase, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			// Keep the port open until the observer has exited. A driver's
			// second connection for CancelRequest would also get no reply.
			t.Cleanup(func() { _ = ln.Close() })
			sslmode := "disable"
			if phase == "ssl" {
				sslmode = "require"
			}
			dsn := "postgres://observer@" + ln.Addr().String() + "/scheduler?sslmode=" + sslmode
			t.Setenv("LAMP_POSTGRES_DIRECT_DSN", dsn)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Error("evolution observer did not stop")
				}
			})
			go func() {
				defer close(done)
				new(Host).observeEvolution(ctx, dsn)
			}()

			if err := ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			conn, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			peer := pgproto3.NewBackend(conn, conn)
			start, err := peer.ReceiveStartupMessage()
			if phase == "ssl" {
				if _, ok := start.(*pgproto3.SSLRequest); err != nil || !ok {
					t.Fatalf("expected PostgreSQL SSLRequest, got %T (%v)", start, err)
				}
			} else if _, ok := start.(*pgproto3.StartupMessage); err != nil || !ok {
				t.Fatalf("expected PostgreSQL startup, got %T (%v)", start, err)
			}
			if phase == "listen" {
				peer.Send(&pgproto3.AuthenticationOk{})
				peer.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := peer.Flush(); err != nil {
					t.Fatal(err)
				}
				msg, err := peer.Receive()
				query, ok := msg.(*pgproto3.Query)
				if err != nil || !ok || !strings.HasPrefix(strings.ToUpper(query.String), "LISTEN ") ||
					!strings.Contains(query.String, "lamp_evolution_observe") {
					t.Fatalf("expected evolution LISTEN, got %T (%v)", msg, err)
				}
			}

			// Withhold the server reply. The observer can return while a driver
			// goroutine still owns this socket, so require the peer to see EOF.
			if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			cancel()
			if _, err := io.Copy(io.Discard, conn); err != nil && !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("cancellation left the evolution session open during %s: %v", phase, err)
			}
		})
	}
}
