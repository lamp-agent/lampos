package pgpool

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Listener owns one direct PostgreSQL session. Notify is a coalesced signal
// to read durable work, never a count or a transport for the payload.
type Listener struct {
	Notify <-chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

// Listen returns only after LISTEN has succeeded. Use DirectDSN, never a
// transaction pooler. The caller must scan once after initial registration.
func Listen(parent context.Context, dsn, channel string) (*Listener, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" || channel == "" || len(channel) > 63 || strings.IndexByte(channel, 0) >= 0 {
		return nil, errors.New("invalid PostgreSQL listener settings")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL listener DSN")
	}
	// A LISTEN session has no work to cancel on a second connection.
	// Permit pgx's initial and fallback dials, but not an asynchronous
	// CancelRequest from a detached context, even on a failed handshake.
	type setupKey struct{}
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(c context.Context, network, address string) (net.Conn, error) {
		if c.Value(setupKey{}) != true {
			return nil, context.Canceled
		}
		return dial(c, network, address)
	}
	sql := "LISTEN " + pgx.Identifier{channel}.Sanitize()
	ctx, cancel := context.WithCancel(parent)
	connect := func() (*pgx.Conn, error) {
		setup, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		conn, err := pgx.ConnectConfig(context.WithValue(setup, setupKey{}, true), cfg.ConnConfig)
		if err != nil {
			return nil, errors.New("connect PostgreSQL listener")
		}
		if _, err := conn.Exec(setup, sql); err != nil || setup.Err() != nil {
			closeListenerConn(conn)
			return nil, errors.New("register PostgreSQL listener")
		}
		return conn, nil
	}
	conn, err := connect()
	if err != nil {
		cancel()
		if parent.Err() != nil {
			return nil, parent.Err()
		}
		return nil, err
	}
	wake := make(chan struct{}, 1)
	l := &Listener{Notify: wake, cancel: cancel, done: make(chan struct{})}
	go l.run(ctx, conn, connect, wake)
	return l, nil
}

func (l *Listener) run(ctx context.Context, conn *pgx.Conn, connect func() (*pgx.Conn, error), wake chan<- struct{}) {
	defer close(l.done)
	defer close(wake)
	defer l.cancel()
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			closeListenerConn(conn)
			for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
				if conn, err = connect(); err == nil {
					break
				}
			}
			// A notification may have been lost while disconnected.
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// Close cancels a pending read or reconnect and joins the session owner.
func (l *Listener) Close() error {
	l.cancel()
	<-l.done
	return nil
}

func closeListenerConn(conn *pgx.Conn) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_ = conn.Close(ctx)
	// An interrupted Exec may already have started asynchronous cleanup.
	select {
	case <-conn.PgConn().CleanupDone():
	case <-ctx.Done():
	}
}
