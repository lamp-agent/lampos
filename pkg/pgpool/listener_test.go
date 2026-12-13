package pgpool

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPoolTransactionsListenerCanceledStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	l, err := Listen(ctx, "postgres://127.0.0.1/lamp", "wake")
	if l != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled owner acquired a listener or lost its cancellation", err)
	}
}

type listenerFixture struct {
	ctx      context.Context
	probe    *pgx.Conn
	name     string
	listener *Listener
	cancel   context.CancelFunc
}

func newListenerFixture(t *testing.T) listenerFixture {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	name := "lamp_listener_" + strings.ToLower(rand.Text())
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("expected a PostgreSQL fixture URL")
	}
	q := u.Query()
	q.Set("application_name", name)
	u.RawQuery = q.Encode()

	ctx, done := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(done)
	// Establish the sender first. The test can notify immediately after
	// Listen returns without a connection setup delay hiding startup races.
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("could not parse the PostgreSQL fixture settings")
	}
	probe, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		t.Fatal("could not open the test notification sender")
	}
	t.Cleanup(func() { _ = probe.Close(context.Background()) })
	owner, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	l, err := Listen(owner, u.String(), name)
	if err != nil {
		t.Fatal("could not establish LISTEN")
	}
	return listenerFixture{ctx: ctx, probe: probe, name: name, listener: l, cancel: cancel}
}

// Restrict every backend observation and termination to this test's named
// client session on this database under the same login as the sender.
const listenerBackend = ` FROM pg_catalog.pg_stat_activity
 WHERE datname=current_database() AND usename=session_user
 AND backend_type='client backend' AND application_name=$1 AND pid<>pg_backend_pid()`

func (f listenerFixture) pid(t *testing.T) int {
	t.Helper()
	var pid, count int
	if err := f.probe.QueryRow(f.ctx, "SELECT coalesce(min(pid),0),count(*)"+listenerBackend, f.name).Scan(&pid, &count); err != nil || count > 1 {
		t.Fatal("expected at most one owned listener backend", count, err)
	}
	return pid
}

func (f listenerFixture) wake(t *testing.T, reason string) {
	t.Helper()
	select {
	case _, ok := <-f.listener.Notify:
		if !ok {
			t.Fatalf("listener closed before %s", reason)
		}
	case <-f.ctx.Done():
		t.Fatalf("missing wake for %s", reason)
	}
}

func TestPoolTransactionsListenerReconnect(t *testing.T) {
	f := newListenerFixture(t)
	defer f.listener.Close()
	select {
	case <-f.listener.Notify:
		t.Fatal("initial subscription emitted a recovery hint")
	default:
	}
	send := func() {
		t.Helper()
		if _, err := f.probe.Exec(f.ctx, "SELECT pg_notify($1,'')", f.name); err != nil {
			t.Fatal(err)
		}
	}
	send()
	f.wake(t, "initial notification")
	old := f.pid(t)
	if old == 0 {
		t.Fatal("subscription has no backend")
	}
	var terminated bool
	if err := f.probe.QueryRow(f.ctx, "SELECT pg_terminate_backend(pid,3000)"+listenerBackend+" AND pid=$2", f.name, old).Scan(&terminated); err != nil || !terminated {
		t.Fatal("could not disconnect the test listener", err)
	}
	// No publisher runs in this interval. A rescan is needed even if every
	// notification during the disconnect was lost.
	f.wake(t, "recovery rescan")
	if next := f.pid(t); next == 0 || next == old {
		t.Fatal("recovery hint arrived without a replacement subscription")
	}
	send()
	f.wake(t, "notification after reconnect")
}

func (f listenerFixture) await(t *testing.T, what string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-tick.C:
		case <-f.ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestPoolTransactionsListenerShutdownWithFullQueue(t *testing.T) {
	for _, mode := range []string{"cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			f := newListenerFixture(t)
			if cap(f.listener.Notify) != 1 {
				t.Fatal("expected a single pending wake")
			}
			// Distinct payloads defeat PostgreSQL's same-transaction
			// coalescing. Leave the application queue full through Close.
			if _, err := f.probe.Exec(f.ctx, "SELECT pg_notify($1,i::text) FROM generate_series(1,64) i", f.name); err != nil {
				t.Fatal(err)
			}
			f.await(t, "a full wake queue", func() bool { return len(f.listener.Notify) == cap(f.listener.Notify) })
			gone := func() bool { return f.pid(t) == 0 }
			if mode == "cancel" {
				f.cancel()
				// Close must not be what reclaims the canceled owner's backend.
				f.await(t, "owner cancellation to disconnect", gone)
			}
			closed := make(chan error, 2)
			for range 2 {
				go func() { closed <- f.listener.Close() }()
			}
			for range 2 {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-f.ctx.Done():
					t.Fatal("Close blocked behind a saturated wake queue")
				}
			}
			f.await(t, "listener backend shutdown", gone)
			// Close must join the producer. Its final buffered hint may
			// still be read, but there can be no live producer afterward.
			if len(f.listener.Notify) > 0 {
				<-f.listener.Notify
			}
			select {
			case _, ok := <-f.listener.Notify:
				if ok {
					t.Fatal("unexpected additional wake after shutdown")
				}
			default:
				t.Fatal("Close returned before notification delivery stopped")
			}
		})
	}
}
