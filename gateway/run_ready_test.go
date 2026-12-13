package gateway

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/scheduler"
	"github.com/redis/go-redis/v9"
)

type readyProbeStore struct {
	*store.Postgres
	idle chan struct{}
}

func (p *readyProbeStore) ClaimRun(ctx context.Context, name string, ttl time.Duration) (*store.Run, error) {
	r, err := p.Postgres.ClaimRun(ctx, name, ttl)
	if err == nil && r == nil {
		select {
		case p.idle <- struct{}{}:
		default:
		}
	}
	return r, err
}

type occupiedModel struct {
	providers.Loopback
	started chan struct{}
}

func (m occupiedModel) Stream(ctx context.Context, _ providers.ChatRequest, _ func(providers.ChatDelta) error) error {
	close(m.started)
	<-ctx.Done()
	return ctx.Err()
}

// An admission on a saturated Runtime should wake a different replica well
// before its next poll. Disconnect only this fixture's Valkey clients and
// prove that the very same SQL claim loop still recovers unannounced work.
func TestRunReadyAcrossReplicasAndValkeyDisconnect(t *testing.T) {
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_VALKEY_ADDR")
	}
	dsn = agentFixturePostgres(t, dsn)
	proxy, disconnect := interruptibleValkey(t, addr)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	const sweep = 3 * time.Second
	node := func(name string, model providers.ChatProvider) (*service, *readyProbeStore) {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		repo := &readyProbeStore{Postgres: store.NewPostgres(db), idle: make(chan struct{}, 1)}
		cache := redis.NewClient(&redis.Options{Addr: proxy, ContextTimeoutEnabled: true, MaxRetries: -1, DialerRetries: 1})
		s := &service{roles: Roles{Harness: true}, db: db, cache: cache}
		t.Cleanup(s.close)
		b, err := scheduler.NewReadyBus(cache, scheduler.Settings{ReadyTransport: "streams", ReadyShards: 2})
		if err != nil {
			t.Fatal(err)
		}
		s.kernel, err = engine.NewProfileFixture(engine.Config{
			Store: repo, Durable: repo, RuntimeID: name, MaxWorkers: 1,
			RunPollInterval: sweep, NotifyReady: b.Enqueue,
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		s.subscribeReady(ctx, b)
		return s, repo
	}
	occupied := occupiedModel{started: make(chan struct{})}
	writer, repo := node("writer", occupied)
	submit := func(user string) store.Run {
		t.Helper()
		owner := api.Scope{TenantID: "wake", UserID: user}
		_, room, err := repo.EnsureDot(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		r, err := writer.kernel.SubmitRun(ctx, owner, room.ID, user, engine.TurnInput{Text: "test"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	submit("busy")
	select {
	case <-occupied.started:
	case <-ctx.Done():
		t.Fatal("local worker never started")
	}
	_, peer := node("reader", providers.Loopback{})
	idle := func() {
		t.Helper()
		select {
		case <-peer.idle:
		case <-ctx.Done():
			t.Fatal("peer never polled SQL")
		}
	}
	await := func(r store.Run, limit time.Duration) {
		t.Helper()
		start := time.Now()
		for {
			cur, err := peer.GetRun(ctx, r.Owner, r.ID)
			if err != nil {
				t.Fatal(err)
			}
			if cur.Status == store.RunCompleted && cur.LeaseEpoch == 1 {
				t.Logf("%s completed in %s", r.Owner.UserID, time.Since(start))
				return
			}
			if time.Since(start) >= limit || cur.Status != store.RunRunning && cur.Status != store.RunQueued {
				t.Fatalf("%s status=%s epoch=%d", r.Owner.UserID, cur.Status, cur.LeaseEpoch)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	idle()
	await(submit("signaled"), sweep/2)
	disconnect()
	if writer.cache.Ping(ctx).Err() == nil {
		t.Fatal("cache connection was not interrupted")
	}
	idle()
	await(submit("missed"), sweep+time.Second)
}
