package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/computer/cluster"
	"github.com/lamp-agent/lampos/computer/drivers/mock"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// Count real snapshot reads and learn the exact window key from the cache
// contract. A test-side Recall must not silently hide a failed prewarm.
type prewarmRepository struct {
	store.Repository
	recalls atomic.Int32
}

func (p *prewarmRepository) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	p.recalls.Add(1)
	return p.Repository.Recall(ctx, o, id)
}

// Embed the actual PostgreSQL repository so cache hits use the same head
// projection as production while counting full recalls on misses.
type observedPrewarmPostgres struct {
	*store.Postgres
	recalls atomic.Int32
}

func (p *observedPrewarmPostgres) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	p.recalls.Add(1)
	return p.Postgres.Recall(ctx, o, id)
}

type prewarmWindows struct {
	*store.RedisCache
	key  atomic.Pointer[string]
	rank atomic.Pointer[prewarmRankReceipt]
}

func (w *prewarmWindows) Store(ctx context.Context, key string, window harness.Window, ttl time.Duration) error {
	w.key.CompareAndSwap(nil, &key)
	return w.RedisCache.Store(ctx, key, window, ttl)
}

type prewarmRankReceipt struct {
	stored  []byte
	matched bool
	ttl     time.Duration
}

func (w *prewarmWindows) StoreMemoryRanks(ctx context.Context, digest string, data []byte, ttl time.Duration) {
	w.RedisCache.StoreMemoryRanks(ctx, digest, data, ttl)
	// Observe the short-lived entry immediately, independently of the time
	// required to restore, pause and archive a separate computer carrier.
	stored := w.RedisCache.LoadMemoryRanks(ctx, digest)
	w.rank.Store(&prewarmRankReceipt{stored: stored, matched: bytes.Equal(data, stored), ttl: ttl})
}

type prewarmLedger struct {
	quota.Ledger
	charges atomic.Int32
}

func (l *prewarmLedger) Reserve(ctx context.Context, s quota.Scope, limit quota.Limits, c quota.Charge) (quota.Reservation, error) {
	l.charges.Add(1)
	return l.Ledger.Reserve(ctx, s, limit, c)
}

func (l *prewarmLedger) Settle(ctx context.Context, reserved quota.Reservation, actual int64) error {
	l.charges.Add(1)
	return l.Ledger.Settle(ctx, reserved, actual)
}

// The real lifecycle manager archives and restores an isolated mock carrier.
// Only the lifecycle clock moves; workload identities retain their real TTLs.
func coldPrewarmComputer(t *testing.T, rt *service, runtimeURL string, keys map[string]*identity.Authority, owner api.Scope, now func() time.Time) (*lifecycle.Manager, *atomic.Int32) {
	t.Helper()
	ctx := t.Context()
	key := bytes.Repeat([]byte{22}, 32)
	driver, err := mock.New(t.TempDir(), key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { driver.Close() })
	archive, err := snapshot.New(snapshot.NewMemory(), "prewarm-fixture", snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := node.New(node.Config{ID: "prewarm-node", StateDir: t.TempDir(), GuestKey: key, Personal: driver, Workers: driver, Archive: archive})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { agent.Close() })
	fleet, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = fleet.Heartbeat(ctx, scheduler.Node{ID: "prewarm-node", Capacity: scheduler.Resources{CPUMillis: 5000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}}); err != nil {
		t.Fatal(err)
	}
	manager, err := lifecycle.New(lifecycle.Config{Repository: lifecycle.NewMemory(), Allocator: fleet, Nodes: agent, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = manager.Wake(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if err = manager.Evict(ctx, owner); err != nil {
		t.Fatal(err)
	}
	computer, err := host.New(ctx, host.Config{HostID: "prewarm-host", JobDir: t.TempDir(), Cluster: &cluster.Hands{Manager: manager}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(computer.Close)
	check, err := host.NewLeaseChecker(runtimeURL, keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	handler, err := computer.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	calls := new(atomic.Int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	rt.config.Hands = HandsConfig{URL: server.URL}
	rt.hands, err = newHands(rt.config.Hands, func(string) string { return "" }, server.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	rt.hands.enableIdentity(nil, keys[identity.Runtime])
	return manager, calls
}

func TestPostgresValkeyPrewarmBFFAbandonedDraft(t *testing.T) {
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if dsn == "" || addr == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_VALKEY_ADDR for cross-service prewarm")
	}
	dsn = agentFixturePostgres(t, dsn)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	pool := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("open isolated PostgreSQL pool")
		}
		return db
	}
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	rt := &service{db: pool(), lockDB: pool(), cache: redis.NewClient(&redis.Options{Addr: addr}), roles: Roles{Harness: true},
		config: Config{Storage: StorageConfig{Driver: "postgres"}}, runtimeAuthority: keys[identity.Runtime], budget: &speculative.SpeculationBudgetGuard{}}
	t.Cleanup(rt.close)
	const hold = 13 * time.Second
	rt.config.Speculative.SpeculativeHoldTTL = hold
	rt.config.Speculative.MinDraftChars = 8
	pg := store.NewPostgres(rt.db)
	rt.agents, rt.runs, rt.workbenchHistory = registry.NewPostgres(rt.db), pg, pg
	rt.admission = store.NewPostgresAdmission(rt.lockDB)
	cold := &observedPrewarmPostgres{Postgres: pg}
	windows := &prewarmWindows{RedisCache: store.NewRedisCache(rt.cache)}
	rt.repo, err = store.NewCached(cold, windows, store.CacheOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: newUUID(), UserID: newUUID()}
	if _, _, err = pg.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	const id = "prewarm-workspace"
	_, err = rt.agents.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{
		SystemPrompt: "Help with projects.", SandboxPolicy: registry.PersonalComputer, MemoryPolicy: registry.GlobalAndAgent,
		ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"search_memory"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := pg.OpenAgentSession(ctx, owner, id, "")
	if err != nil {
		t.Fatal(err)
	}
	for i, ev := range []harness.SessionEvent{
		{Role: api.User, Modality: api.Text, Text: "Earlier project note"},
		{Role: api.System, Modality: api.Summary, Text: "Committed project summary", CoveredThrough: 1},
		{Role: api.User, Modality: api.Text, Text: "Latest project note"},
	} {
		ev.ID, ev.Owner, ev.SessionID, ev.DotID = newUUID(), owner, s.ID, s.DotID
		if err = pg.Append(ctx, ev, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	history, err := pg.History(ctx, owner, s.ID, 0, 10)
	if err != nil || len(history) != 3 {
		t.Fatal("expected three initial canonical events", err)
	}
	initial, err := rt.repo.Recall(ctx, owner, s.ID)
	if err != nil || windows.key.Load() == nil || initial.Head != 3 || initial.Summary == nil || len(initial.Events) != 1 {
		t.Fatal("missing committed summary and tail", err)
	}
	windowKey := *windows.key.Load()
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = rt.cache.Del(c, windowKey).Err()
	})
	if n, err := rt.cache.Del(ctx, windowKey).Result(); err != nil || n != 1 {
		t.Fatal("could not evict hot window", err)
	}
	fact := harness.Memory{ID: newUUID(), Owner: owner, DotID: s.DotID, AgentID: s.AgentID, Scope: harness.AgentScoped, Fact: "Workspace code uses paired reviews."}
	if err = pg.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	ledger := &prewarmLedger{Ledger: quota.NewValkey(rt.cache)}
	var chatCalls atomic.Int32
	rt.kernel, err = engine.New(engine.Config{Store: rt.repo, Memory: rt.repo, TemporalMemory: memory.Postgres{DB: rt.db}, Agents: rt.agents, Admission: rt.admission, Durable: pg, Quota: ledger,
		Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			chatCalls.Add(1)
			return providers.Loopback{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var clock atomic.Int64
	clock.Store(start.UnixNano())
	now := func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	back := httptest.NewUnstartedServer(nil)
	t.Cleanup(func() { _ = back.Listener.Close() })
	manager, calls := coldPrewarmComputer(t, rt, "http://"+back.Listener.Addr().String(), keys, owner, now)
	state := func() lifecycle.Record {
		t.Helper()
		r, err := manager.Get(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	before := state()
	if before.Tier != lifecycle.Cold || before.Snapshot == nil || before.Current.NodeID != "" {
		t.Fatal("computer must begin with an archived cold workspace")
	}
	ready := func() bool { return true }
	back.Config.Handler = rt.handler(ready)
	back.Start()
	t.Cleanup(back.Close)
	brain, err := newBrainClient(back.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	gw := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
	t.Cleanup(gw.close)
	front := httptest.NewServer(gw.handler(ready))
	t.Cleanup(front.Close)
	bff, err := app.Open(ctx, app.Config{GatewayURL: front.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bff.Close() })
	web := httptest.NewServer(bff)
	t.Cleanup(web.Close)
	send := func(who api.Scope, sid string, want ...int) {
		t.Helper()
		token, err := keys[identity.Gateway].MintAccess(who)
		if err != nil {
			t.Fatal(err)
		}
		c := splitAgentClient{t, web.URL + "/bff/v1", token}
		c.request("POST", "/sessions/"+sid+"/prewarm", "", map[string]any{"draft_text": "Open the workspace and edit the Go code in main.go", "client_timestamp_ms": time.Now().UnixMilli()}, nil, want...)
	}
	// A valid token for the same user ID in another tenant conveys no access.
	send(api.Scope{TenantID: newUUID(), UserID: owner.UserID}, s.ID, 403, 404)
	shedOwner := api.Scope{TenantID: owner.TenantID, UserID: newUUID()}
	_, shedSession, err := pg.EnsureDot(ctx, shedOwner)
	if err != nil {
		t.Fatal(err)
	}
	var checks atomic.Int32
	rt.budget.SetWorkerLoad(func() (int, int) { checks.Add(1); return 81, 100 })
	send(shedOwner, shedSession.ID, 204)
	if checks.Load() == 0 || calls.Load() != 0 || cold.recalls.Load() != 1 || state().Tier != lifecycle.Cold {
		t.Fatal("rejected or shed draft triggered speculative work")
	}
	rt.budget.SetWorkerLoad(func() (int, int) { return 80, 100 })
	send(owner, s.ID, 204)
	var hot lifecycle.Record
	for {
		hot = state()
		if hot.Tier == lifecycle.Hot && !hot.SpeculativeUntil.IsZero() && windows.rank.Load() != nil {
			if n, err := rt.cache.Exists(ctx, windowKey).Result(); err != nil {
				t.Fatal(err)
			} else if n == 1 {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("prewarm incomplete: tier=%s, computer calls=%d, SQL recalls=%d, memory ranked=%t", hot.Tier, calls.Load(), cold.recalls.Load(), windows.rank.Load() != nil)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if hot.ActiveLeaseCount != 0 || !hot.SpeculativeCold || hot.SpeculativeUntil.Sub(now()) != hold || hot.Current.Generation <= before.LastGeneration || calls.Load() != 1 {
		t.Fatalf("expected one signed wake with a bounded hold, leases=%d hold=%s calls=%d", hot.ActiveLeaseCount, hot.SpeculativeUntil.Sub(now()), calls.Load())
	}
	readAt := time.Now()
	restored, err := rt.repo.Recall(ctx, owner, s.ID)
	t.Logf("authorized prewarmed window recall took %s", time.Since(readAt))
	if err != nil || cold.recalls.Load() != 2 || restored.Head != initial.Head || restored.Summary == nil || restored.Summary.ID != initial.Summary.ID || len(restored.Events) != 1 || restored.Events[0].ID != initial.Events[0].ID {
		t.Fatal("prewarmed window did not serve the original summary and tail without another SQL recall", err)
	}
	if ttl, err := rt.cache.PTTL(ctx, windowKey).Result(); err != nil || ttl <= 0 || ttl > time.Minute {
		t.Fatal("missing bounded hot-window TTL", err)
	}
	for _, other := range []api.Scope{{TenantID: newUUID(), UserID: owner.UserID}, shedOwner} {
		if _, err := rt.repo.Recall(ctx, other, s.ID); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("authorized cache head check accepted an unrelated viewer", err)
		}
	}
	clock.Store(hot.SpeculativeUntil.Add(-time.Millisecond).UnixNano())
	if err = manager.Reap(ctx); err != nil || state().Tier != lifecycle.Hot {
		t.Fatal("hold released before expiry", err)
	}
	clock.Store(hot.SpeculativeUntil.Add(time.Millisecond).UnixNano())
	if err = manager.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	after := state()
	if after.Tier != lifecycle.Cold || !after.SpeculativeUntil.IsZero() || after.SpeculativeCold || after.ActiveLeaseCount != 0 || after.Current.NodeID != "" || after.Snapshot == nil || len(after.Retired) != 0 || len(after.Releases) != 0 {
		t.Fatal("abandoned prewarm retained live compute or lost its archived workspace")
	}
	rt.stopPrewarm()
	rank := windows.rank.Load()
	if !rank.matched || rank.ttl <= 0 || rank.ttl > 30*time.Second || !bytes.Contains(rank.stored, []byte(fact.ID)) {
		t.Fatalf("missing or incorrect memory rank in Valkey (matched=%t bytes=%d ttl=%s)", rank.matched, len(rank.stored), rank.ttl)
	}
	if bytes.Contains(rank.stored, []byte("workspace")) || bytes.Contains(rank.stored, []byte(fact.Fact)) {
		t.Fatal("shared memory rank cache must exclude raw draft and fact data")
	}
	current, err := pg.History(ctx, owner, s.ID, 0, 10)
	if err != nil || !reflect.DeepEqual(history, current) {
		t.Fatal("draft changed the committed session history", err)
	}
	var runs, events, outbox int
	if err = rt.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM agent_runs),(SELECT count(*) FROM session_events),(SELECT count(*) FROM outbox_events)`).Scan(&runs, &events, &outbox); err != nil {
		t.Fatal(err)
	}
	if runs != 0 || events != 3 || outbox != 0 || ledger.charges.Load() != 0 || chatCalls.Load() != 0 || calls.Load() != 1 || cold.recalls.Load() != 2 {
		t.Fatalf("unexpected prewarm effects: runs=%d events=%d outbox=%d charges=%d chat=%d wake=%d recalls=%d", runs, events, outbox, ledger.charges.Load(), chatCalls.Load(), calls.Load(), cold.recalls.Load())
	}
}
