package scheduler

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	_ "github.com/lib/pq"
)

// Fleet admission sees every node in its schema. Give each test a private
// schema before creating nodes or issuing a placement request.
func schedulerPostgresPools(t testing.TB) (*sql.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for PostgreSQL scheduler tests")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := "lamp_scheduler_test_" + hex.EncodeToString(nonce[:])
	if _, err := admin.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema+",pg_catalog,public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",pg_catalog,public"
	}
	open := func() *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(4)
		t.Cleanup(func() { db.Close() })
		return db
	}
	a, b := open(), open()
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	for _, name := range paths {
		sqlUp, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(t.Context(), a, sqlUp); err != nil {
			t.Fatalf("applying %s: %v", filepath.Base(name), err)
		}
	}
	return a, b
}

// The real SQL checks deliberately reject both expired and future reports.
// Freeze only this private schema's liveness clock so host clock corrections
// cannot invalidate an unrelated capacity or transaction assertion.
func fixedHeartbeatClock(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), `CREATE FUNCTION clock_timestamp() RETURNS timestamptz
		LANGUAGE sql STABLE AS $$ SELECT timestamptz '2030-01-01 00:00:00+00' $$`); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresReservationsAcrossReplicas(t *testing.T) {
	db1, db2 := schedulerPostgresPools(t)
	fixedHeartbeatClock(t, db1)
	first, err := NewPostgres(db1, Config{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewPostgres(db2, Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	n := Node{ID: "node-a", Capacity: Resources{CPUMillis: 1000, MemoryBytes: 101, DiskBytes: 200}, OtherUsed: Resources{MemoryBytes: 1}}
	if err := first.Heartbeat(ctx, n); err != nil {
		t.Fatal(err)
	}
	req := Request{Owner: api.Scope{TenantID: "test-tenant", UserID: "alex"}, SandboxID: "desktop", OperationID: "wake-1",
		PreferredNode: n.ID, Resources: Resources{CPUMillis: 100, MemoryBytes: 10, DiskBytes: 1}}
	provisionSchedulerOwner(t, db1, req.Owner)
	provisionSchedulerOwner(t, db1, api.Scope{TenantID: "other", UserID: "alex"})
	want := Placement{NodeID: n.ID, SandboxID: req.SandboxID, OperationID: req.OperationID, Resources: req.Resources}
	replicas := []*Postgres{first, second}
	parallel := func(count int, action func(int, *Postgres) error) []error {
		t.Helper()
		all := make([]error, count)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range count {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				all[i] = action(i, replicas[i%len(replicas)])
			}()
		}
		close(start)
		wg.Wait()
		return all
	}
	identical := parallel(24, func(_ int, p *Postgres) error {
		got, err := p.Reserve(ctx, req)
		if err == nil && got != want {
			return errors.New("retry returned a different placement")
		}
		return err
	})
	for _, err := range identical {
		if err != nil {
			t.Fatal(err)
		}
	}
	changed := req
	changed.Resources.MemoryBytes++
	if _, err := second.Reserve(ctx, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mismatched replay", err)
	}
	changed = req
	changed.AvoidNode = "other-node"
	if _, err := second.Reserve(ctx, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed avoidance replayed", err)
	}
	if err := second.Release(ctx, api.Scope{TenantID: "other", UserID: "alex"}, req.SandboxID, req.OperationID); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign owner touched reservation", err)
	}
	// Two schedulers race for the nine slots left after the single replayed
	// allocation. Each request competes for CPU and memory on the same row.
	out := parallel(32, func(i int, p *Postgres) error {
		next := req
		next.OperationID = fmt.Sprintf("parallel-%d", i)
		if i%2 == 0 {
			next.PreferredNode = ""
		}
		_, err := p.Reserve(ctx, next)
		return err
	})
	successes := 0
	for _, err := range out {
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrCapacity) {
			t.Fatal(err)
		}
	}
	if successes != 9 {
		t.Fatalf("expected nine new reservations; got %d", successes)
	}
	resumable := func(owner api.Scope, expected bool) {
		t.Helper()
		got, err := second.CanResume(ctx, owner, req.SandboxID, req.OperationID)
		if err != nil || got != expected {
			t.Fatalf("CanResume=%v, want %v: %v", got, expected, err)
		}
	}
	// A full node can resume its own charge. A later capacity reduction
	// makes the same receipt ineligible without changing its accounting.
	resumable(req.Owner, true)
	resumable(api.Scope{TenantID: "other", UserID: req.Owner.UserID}, false)
	smaller := n
	smaller.Capacity.MemoryBytes--
	if err := first.Heartbeat(ctx, smaller); err != nil {
		t.Fatal(err)
	}
	resumable(req.Owner, false)
	if err := second.SetDraining(ctx, n.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := first.Heartbeat(ctx, n); err != nil {
		t.Fatal(err)
	}
	resumable(req.Owner, false)
	status, err := first.Nodes(ctx)
	if err != nil || len(status) != 1 || !status[0].Draining || status[0].Reservations != 10 || status[0].Reserved != (Resources{1000, 100, 10}) {
		t.Fatal("heartbeat lost admission state", status, err)
	}
	if pl, err := second.Reserve(ctx, req); err != nil || pl != want {
		t.Fatal("a receipt must survive drain", pl, err)
	}
	for _, err := range parallel(24, func(_ int, p *Postgres) error { return p.Release(ctx, req.Owner, req.SandboxID, req.OperationID) }) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := first.Reserve(ctx, req); !errors.Is(err, ErrReleased) {
		t.Fatal("replayed released generation", err)
	}
	if err := first.SetDraining(ctx, n.ID, false); err != nil {
		t.Fatal(err)
	}
	resumable(req.Owner, false)
	status, err = second.Nodes(ctx)
	if err != nil || len(status) != 1 || status[0].Reserved != (Resources{900, 90, 9}) || status[0].Reservations != 9 {
		t.Fatal("duplicate refund", status, err)
	}
}

func TestPostgresLocalityFallbackAndRollback(t *testing.T) {
	db, peer := schedulerPostgresPools(t)
	fixedHeartbeatClock(t, db)
	p, err := NewPostgres(db, Config{HeartbeatTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	nodes := []Node{{ID: "warm", Capacity: Resources{1000, 1000, 100}}, {ID: "cold", Capacity: Resources{1000, 1000, 100}}}
	for _, n := range nodes {
		if err := p.Heartbeat(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
	req := Request{Owner: api.Scope{TenantID: "org", UserID: "user"}, SandboxID: "box", OperationID: "wake-1",
		PreferredNode: "warm", Resources: Resources{10, 10, 2}}
	provisionSchedulerOwner(t, db, req.Owner)
	avoid := req
	avoid.PreferredNode, avoid.AvoidNode, avoid.OperationID = "", "cold", "retry-on-peer"
	if res, err := p.Reserve(ctx, avoid); err != nil || res.NodeID != "warm" {
		t.Fatal("soft avoidance did not choose the available peer", res, err)
	}
	if err := p.Release(ctx, avoid.Owner, avoid.SandboxID, avoid.OperationID); err != nil {
		t.Fatal(err)
	}
	pl, err := p.Reserve(ctx, req)
	if err != nil || pl.NodeID != "warm" {
		t.Fatal("local warm placement", pl, err)
	}
	if _, err := peer.ExecContext(ctx, "UPDATE computer_nodes SET last_heartbeat=clock_timestamp()-interval '1 hour' WHERE node_id='warm'"); err != nil {
		t.Fatal(err)
	}
	if same, err := p.Reserve(ctx, req); err != nil || same != pl {
		t.Fatal("stale host changed existing assignment", same, err)
	}
	req.OperationID = "wake-2"
	if next, err := p.Reserve(ctx, req); err != nil || next.NodeID != "cold" {
		t.Fatal("missing cold fallback", next, err)
	}
	// Identical caller-generated IDs in a different tenant identify another
	// reservation. Its release must leave the first tenant's capacity intact.
	foreign := req
	foreign.Owner.TenantID = "other-org"
	provisionSchedulerOwner(t, db, foreign.Owner)
	if _, err := p.Reserve(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(ctx, foreign.Owner, foreign.SandboxID, foreign.OperationID); err != nil {
		t.Fatal(err)
	}
	if got, err := p.Reserve(ctx, req); err != nil || got.NodeID != "cold" {
		t.Fatal("other tenant released this generation", err)
	}
	// Reject the receipt after the node was charged. Neither its counters nor
	// its operation key may leak from the failed transaction.
	if _, err := peer.ExecContext(ctx, "ALTER TABLE computer_reservations ADD CONSTRAINT fail_receipt CHECK (operation_id <> 'reject')"); err != nil {
		t.Fatal(err)
	}
	req.OperationID = "reject"
	if _, err := p.Reserve(ctx, req); err == nil || errors.Is(err, ErrCapacity) {
		t.Fatal("failed receipt was admitted", err)
	}
	if _, err := peer.ExecContext(ctx, "ALTER TABLE computer_reservations DROP CONSTRAINT fail_receipt"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reserve(ctx, req); err != nil {
		t.Fatal("retry after a rolled-back receipt", err)
	}
	rows, err := p.Nodes(ctx)
	if err != nil || len(rows) != 2 || rows[0].ID != "cold" || rows[0].Reserved != (Resources{20, 20, 4}) || rows[0].Reservations != 2 {
		t.Fatal("rollback leaked capacity", rows, err)
	}
	if _, err := peer.ExecContext(ctx, "UPDATE computer_nodes SET last_heartbeat=clock_timestamp()+interval '1 minute' WHERE node_id='cold'"); err != nil {
		t.Fatal(err)
	}
	req.OperationID = "after-clock-shift"
	if _, err := p.Reserve(ctx, req); !errors.Is(err, ErrCapacity) {
		t.Fatal("future-dated heartbeat admitted", err)
	}
}

func provisionSchedulerOwner(t testing.TB, db *sql.DB, o api.Scope) {
	t.Helper()
	tenant := sha256.Sum256([]byte(o.TenantID))
	if _, err := db.ExecContext(t.Context(), `INSERT INTO users(tenant_id,subject,tenant_subject) VALUES($1,$2,$3)`, tenant[:], o.UserID, []byte(o.TenantID)); err != nil {
		t.Fatal(err)
	}
}
