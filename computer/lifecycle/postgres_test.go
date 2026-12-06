package lifecycle

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lib/pq"
)

func postgresReplicas(t *testing.T) (*Postgres, *Postgres) {
	t.Helper()
	a, b := emptyPostgresReplicas(t)
	migrateVersions(t, a.db, 0, latestMigration(t))
	return a, b
}

// Ordinary fixtures use production's complete sequence. Upgrade boundary
// tests below continue to select the exact historical versions they exercise.
func latestMigration(t *testing.T) int {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	return len(paths)
}

func emptyPostgresReplicas(t *testing.T) (*Postgres, *Postgres) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for real concurrent activity and persistence checks")
	}
	var salt [9]byte
	_, _ = rand.Read(salt[:])
	schema := "sandbox_tiering_" + hex.EncodeToString(salt[:])
	ctx := t.Context()
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	if _, err = admin.ExecContext(ctx, "CREATE SCHEMA "+pq.QuoteIdentifier(schema)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.ExecContext(clean, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(dsn)
	if err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	open := func() *Postgres {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { db.Close() })
		return NewPostgres(db)
	}
	return open(), open()
}

func migrateVersions(t *testing.T, db *sql.DB, from, to int) {
	t.Helper()
	for from != to {
		version, direction := from+1, "up"
		if from > to {
			version, direction = from, "down"
			from--
		} else {
			from++
		}
		pattern := filepath.Join("..", "..", "deploy", "postgres", "migrations", fmt.Sprintf("%04d_*.%s.sql", version, direction))
		paths, err := filepath.Glob(pattern)
		if err != nil || len(paths) != 1 {
			t.Fatalf("expected one migration for %s, got %v: %v", pattern, paths, err)
		}
		body, err := os.ReadFile(paths[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(t.Context(), db, body); err != nil {
			t.Fatalf("%s: %v", filepath.Base(paths[0]), err)
		}
	}
}

func TestPostgresMigrationRoundTrip(t *testing.T) {
	a, _ := emptyPostgresReplicas(t)
	var version string
	if err := a.db.QueryRowContext(t.Context(), "SHOW server_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("PostgreSQL %s", version)
	tableCount := func() int {
		t.Helper()
		var count int
		if err := a.db.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_tables WHERE schemaname=current_schema()`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	latest := latestMigration(t)
	migrateVersions(t, a.db, 0, latest)
	installed := tableCount()
	if installed == 0 {
		t.Fatal("empty install")
	}
	migrateVersions(t, a.db, latest, 0)
	if n := tableCount(); n != 0 {
		t.Fatalf("%d application tables survived full downgrade", n)
	}
	migrateVersions(t, a.db, 0, latest)
	if n := tableCount(); n != installed {
		t.Fatalf("reinstall created %d tables, expected %d", n, installed)
	}
}

func TestPostgresDowngradePreservesCredentialAndInteractionReceipts(t *testing.T) {
	a, _ := emptyPostgresReplicas(t)
	ctx := t.Context()
	for _, tc := range []struct {
		from, to                 int
		script, setup, remaining string
	}{
		{0, 1, "0001_core_identity_and_runs", "INSERT INTO auth_spent_bootstrap(digest) VALUES(decode(repeat('ad',32),'hex'))", "SELECT count(*) FROM auth_spent_bootstrap"},
		{1, 6, "0006_interactive_business_api", `WITH u AS (
  INSERT INTO users(tenant_id,subject) VALUES(decode(repeat('bb',32),'hex'),'budgeted') RETURNING id
), d AS (INSERT INTO dots(user_id) SELECT id FROM u RETURNING id),
s AS (INSERT INTO sessions(dot_id,agent_id,kind) SELECT id,'dot-default','PRIMARY_DOT' FROM d RETURNING id)
INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content,input_tokens,cached_prompt_tokens)
SELECT gen_random_uuid(),id,1,'TEXT','assistant','receipt',12,7 FROM s`, "SELECT count(*) FROM session_events WHERE cached_prompt_tokens=7"},
	} {
		migrateVersions(t, a.db, tc.from, tc.to)
		if _, err := a.db.ExecContext(ctx, tc.setup); err != nil {
			t.Fatal(err)
		}
		down, err := os.ReadFile(filepath.Join("..", "..", "deploy", "postgres", "migrations", tc.script+".down.sql"))
		if err != nil {
			t.Fatal(err)
		}
		if refused := failedMigration(t, ctx, a.db, string(down)); refused.Code != "55000" {
			t.Fatalf("%s: %v", tc.script, refused)
		}
		var count int
		if err := a.db.QueryRowContext(ctx, tc.remaining).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%s lost receipt: %d %v", tc.script, count, err)
		}
	}
}

func TestPostgresClusterDowngradeProtectsWorkspace(t *testing.T) {
	a, _ := emptyPostgresReplicas(t)
	ctx := t.Context()
	migrateVersions(t, a.db, 0, 4)
	m, _, _, _ := testController(t, a)
	if _, err := m.Wake(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if err := m.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	readPlacement := func() string {
		t.Helper()
		var record string
		if err := a.db.QueryRowContext(ctx, "SELECT record::text FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2", testOwner.TenantID, testOwner.UserID).Scan(&record); err != nil {
			t.Fatal(err)
		}
		return record
	}
	before := readPlacement()
	down, err := os.ReadFile(filepath.Join("..", "..", "deploy", "postgres", "migrations", "0004_computer_cluster.down.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if refused := failedMigration(t, ctx, a.db, string(down)); refused.Code != "55000" {
		t.Fatalf("expected live workspace downgrade guard, got %v", refused)
	}
	if after := readPlacement(); after != before {
		t.Fatal("failed downgrade changed the authoritative workspace record")
	}
	if r, err := m.Get(ctx, testOwner); err != nil || r.Tier != Warm {
		t.Fatalf("workspace disappeared after refused downgrade: %v", err)
	}
}

func TestPostgresVisitsDoNotPinConnectionsAndBlockReplicaEviction(t *testing.T) {
	a, b := postgresReplicas(t)
	m, _, _, now := testController(t, a)
	second := *m
	second.cfg.Repository = b
	ready := make(chan struct{})
	end := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- m.WithActive(t.Context(), testOwner, func(ctx context.Context, _ drivers.Spec) error {
			close(ready)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-end:
				return nil
			}
		})
	}()
	select {
	case <-ready:
	case err := <-result:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("visit was not admitted")
	}
	*now = now.Add(time.Hour)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// The first pool has only one connection. It can still serve concurrent
	// queries while the first guest RPC holds its long-lived activity claim.
	if _, err := m.Get(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Wake(ctx, testOwner); err != nil {
		t.Fatal("hot wake waited for an active stream", err)
	}
	if err := second.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if err := second.Evict(ctx, testOwner); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	close(end)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := second.Pause(ctx, testOwner); err != nil {
		t.Fatal(err)
	}
	warm, err := m.Get(ctx, testOwner)
	if err != nil {
		t.Fatal(err)
	}
	n, err := second.EvictNode(ctx, warm.Current.NodeID, 1)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	r, err := m.Get(ctx, testOwner)
	if err != nil || r.Tier != Cold || r.Snapshot == nil || len(r.Retired) > 0 {
		t.Fatal(r, err)
	}
	if _, err := second.Get(ctx, api.Scope{TenantID: "another", UserID: testOwner.UserID}); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-scope metadata", err)
	}
}

func TestPostgresStatusReadsCommittedTransitionWithoutActivityLease(t *testing.T) {
	first, observer := postgresReplicas(t)
	m, _, _, _ := testController(t, first)
	if _, err := m.Wake(t.Context(), testOwner); err != nil {
		t.Fatal(err)
	}
	status := *m
	status.cfg.Repository = observer
	err := first.WithSandbox(t.Context(), testOwner, Exclusive, func(ctx context.Context, s Session) error {
		r, err := s.Load(ctx)
		if err != nil {
			return err
		}
		r.Phase = pausing
		if err := s.Save(ctx, r); err != nil {
			return err
		}
		// A long-running backup retains the transition lock across RPCs.
		// The other controller must still be able to display that transition.
		read, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		got, err := status.Get(read, testOwner)
		if err == nil && (got.Phase != pausing || !got.LastActivity.Equal(r.LastActivity)) {
			t.Errorf("unexpected status during pause: phase %q, activity %v", got.Phase, got.LastActivity)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPostgresRenewsVisitAndCancelsGuestWhenItLosesOwnership(t *testing.T) {
	a, b := postgresReplicas(t)
	m, _, _, _ := testController(t, a)
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	ready := make(chan string, 1)
	result := make(chan error, 1)
	go func() {
		result <- m.WithActive(ctx, testOwner, func(live context.Context, s drivers.Spec) error {
			ready <- s.SandboxID
			<-live.Done()
			return context.Cause(live)
		})
	}()
	var id string
	select {
	case id = <-ready:
	case err := <-result:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	lookup := func() (string, error) {
		var version string
		err := b.db.QueryRowContext(ctx, `SELECT xmin::text FROM computer_sandbox_visits WHERE sandbox_id=$1`, id).Scan(&version)
		return version, err
	}
	first, err := lookup()
	if err != nil {
		t.Fatal(err)
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("activity lease was never renewed")
		case <-tick.C:
			version, err := lookup()
			if err != nil {
				t.Fatal(err)
			}
			if version != first {
				goto renewed
			}
		}
	}
renewed:
	if _, err := b.db.ExecContext(ctx, `DELETE FROM computer_sandbox_visits WHERE sandbox_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, api.ErrConflict) {
			t.Fatal("lost visit did not cancel in-flight guest call", err)
		}
	case <-ctx.Done():
		t.Fatal("guest call continued after losing its activity lease")
	}
}
