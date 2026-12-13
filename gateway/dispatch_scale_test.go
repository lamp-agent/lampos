package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/providers"
)

// Park the first wave inside the model call, with each session writer still
// held. Subsequent waves use the same fixture without the barrier.
type scaleModel struct {
	providers.Loopback
	started chan struct{}
	release chan struct{}
}

func (m scaleModel) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	select {
	case <-m.release:
	default:
		select {
		case m.started <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-m.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return m.Loopback.Stream(ctx, req, emit)
}

// Opt in on a disposable PG17 instance. No external model traffic. Each
// service has a real transaction pool, direct pool, scheduler and turn driver.
func TestPostgresDispatchScale(t *testing.T) {
	if os.Getenv("LAMP_TEST_DISPATCH_SCALE") != "1" || os.Getenv("LAMP_TEST_POSTGRES_DSN") == "" {
		t.Skip("set LAMP_TEST_DISPATCH_SCALE=1 and LAMP_TEST_POSTGRES_DSN")
	}
	dsn := agentFixturePostgres(t, os.Getenv("LAMP_TEST_POSTGRES_DSN"))
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const replicas, tenants, perNode, perTenant = 8, 4, 2, 4
	const writers = replicas * perNode
	model := scaleModel{started: make(chan struct{}, writers), release: make(chan struct{})}
	env := map[string]string{
		"LAMP_PG_LOCK_POOL_BUDGET":       fmt.Sprint(writers),
		"LAMP_PG_LOCK_POOL_REPLICAS":     fmt.Sprint(replicas),
		"LAMP_PG_LOCK_POOL_WAIT_TIMEOUT": "150ms",
		"LAMP_PGPOOL_MAX_CONNS":          "3",
		"LAMP_PGPOOL_MIN_CONNS":          "0",
	}
	getenv := func(k string) string { return env[k] }
	var nodes [replicas]*service
	for i := range nodes {
		s := &service{roles: Roles{Harness: true}}
		nodes[i] = s
		t.Cleanup(s.close)
		var err error
		s.db, err = pgpool.Open(ctx, dsn, 32, getenv)
		if err != nil {
			t.Fatal(err)
		}
		s.lockDB, err = sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.configureSessionLocks(ctx, getenv); err != nil {
			t.Fatal(err)
		}
		repo := store.NewPostgres(s.db)
		s.kernel, err = engine.NewProfileFixture(engine.Config{
			Store: repo, Durable: repo, Admission: s.admission, RuntimeID: fmt.Sprintf("node-%d", i),
			MaxWorkers: 4, TenantMaxWorkers: perTenant, QueueCapacity: 32,
			RunPollInterval: 30 * time.Millisecond,
			Logger:          slog.New(slog.DiscardHandler),
			Chat:            func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	type parent struct {
		room   harness.Session
		origin harness.SessionEvent
	}
	var parents [writers]parent
	for i := range parents {
		repo := store.NewPostgres(nodes[i%replicas].db)
		owner := api.Scope{TenantID: fmt.Sprintf("scale-%d", i%tenants), UserID: fmt.Sprintf("owner-%d", i)}
		_, room, err := repo.EnsureDot(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		origin, err := repo.AppendEvent(ctx, harness.SessionEvent{
			ID: newUUID(), Owner: owner, SessionID: room.ID, DotID: room.DotID,
			Role: api.User, Modality: api.Text, Text: "delegate",
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		room.LastSeq = origin.Seq
		parents[i] = parent{room: room, origin: origin}
	}
	// A busy key on a different replica is not a saturated pool. The
	// second writer must keep trying past 150 ms until its own deadline.
	room := parents[0].room
	if err := nodes[0].admission.WithSessionWrite(ctx, room.Owner, room.ID, func(held context.Context) error {
		wait, finish := context.WithTimeout(held, 230*time.Millisecond)
		defer finish()
		err := nodes[1].admission.WithSessionWrite(wait, room.Owner, room.ID, func(context.Context) error {
			return errors.New("same-session writers overlapped")
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("same-session wait lost its deadline: %w", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	submit := func(waves int) {
		t.Helper()
		for wave := range waves {
			for i, p := range parents {
				s := nodes[(i+wave)%replicas]
				if _, err := s.kernel.Spawn(ctx, p.room, p.origin, engine.SpawnRequest{
					Task: "echo", Mode: harness.Queued,
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	submit(2)
	for n := range writers {
		select {
		case <-model.started:
		case <-ctx.Done():
			t.Fatalf("only %d model calls entered", n)
		}
	}
	for i, s := range nodes {
		active, limit := s.kernel.WorkerLoad()
		st := s.lockDB.Stats()
		if active != perNode || limit != perNode || st.MaxOpenConnections != perNode ||
			st.InUse != perNode || st.OpenConnections != perNode {
			t.Fatalf("node %d worker load %d/%d, locks %+v", i, active, limit, st)
		}
	}
	db := nodes[0].db
	var full int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM (
		SELECT tenant_subject FROM agent_runs GROUP BY tenant_subject
		HAVING count(*) FILTER (WHERE status='RUNNING')=$1
		AND count(DISTINCT parent_session_id) FILTER (WHERE status='RUNNING')=$1
		AND count(*) FILTER (WHERE status='QUEUED')=$1
	) full_tenants`, perTenant).Scan(&full); err != nil || full != tenants {
		t.Fatalf("full tenant count %d, want %d: %v", full, tenants, err)
	}
	attempt := func(ctx context.Context) error {
		return nodes[0].admission.WithSessionWrite(ctx, parents[0].room.Owner, parents[0].room.ID,
			func(context.Context) error { return errors.New("exceeded writer budget") })
	}
	short, finish := context.WithTimeout(ctx, 20*time.Millisecond)
	err := attempt(short)
	finish()
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, store.ErrSessionWriteCapacity) {
		t.Fatalf("caller deadline lost: %v", err)
	}
	start := time.Now()
	err = attempt(ctx)
	rejectedAfter := time.Since(start)
	if !errors.Is(err, store.ErrSessionWriteCapacity) || rejectedAfter < 150*time.Millisecond {
		t.Fatalf("overflow writer: %v after %s", err, rejectedAfter)
	}
	t.Logf("replicas=%d tenants=%d pinned=%d queued=%d overflow rejected after %s", replicas, full, writers, writers, rejectedAfter)
	close(model.release)
	await := func(want int) {
		t.Helper()
		for {
			var total, completed, failed int
			if err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE status='COMPLETED'),
				count(*) FILTER (WHERE status NOT IN ('RUNNING','QUEUED','COMPLETED')
					OR lease_epoch > 1 OR crash_takeover_count <> 0) FROM agent_runs`).Scan(&total, &completed, &failed); err != nil {
				t.Fatal(err)
			}
			if total != want || failed != 0 {
				t.Fatalf("expected %d tasks, got %d, completed %d, unexpected status or reclaim %d", want, total, completed, failed)
			}
			if completed == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	await(2 * writers)
	// Isolate the timed sample from setup, forced blocking and timeout probes.
	start = time.Now()
	submit(4)
	enqueued := time.Since(start)
	await(6 * writers)
	elapsed := time.Since(start)
	t.Logf("%d warm tasks, submit=%s, submit through completion=%s, %.1f tasks/s", 4*writers, enqueued, elapsed, 4*writers/elapsed.Seconds())
}
