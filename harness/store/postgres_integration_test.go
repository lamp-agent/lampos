package store

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func postgresTestPool(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// A scheduler can claim jobs across tenants. Give these tests their own
// schema so they never consume tasks in another test's or deployment's queue.
func isolatedDispatchPools(t *testing.T) (*Postgres, *Postgres) {
	t.Helper()
	admin := postgresTestPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	schema := "lamp_dispatch_test_" + strings.ReplaceAll(newID(), "-", "")
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error("drop isolated dispatch schema", err)
		}
	})
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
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
		t.Cleanup(func() { db.Close() })
		return NewPostgres(db)
	}
	a, b := open(), open()
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	for _, name := range paths {
		migration, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(ctx, a.db, migration); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}

func TestPostgresBootstrapAppendsAndIsolation(t *testing.T) {
	db := postgresTestPool(t)
	p := NewPostgres(db)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "pg-contract", UserID: newID()}
	other := api.Scope{TenantID: o.TenantID + "-other", UserID: o.UserID}
	var primaries [6]harness.Session
	var failures [6]error
	var wg sync.WaitGroup
	for i := range primaries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, primaries[i], failures[i] = p.EnsureDot(ctx, o)
		}()
	}
	wg.Wait()
	s := primaries[0]
	for i, got := range primaries {
		if failures[i] != nil || got != s {
			t.Fatalf("bootstrap #%d: %+v, %v", i, got, failures[i])
		}
	}
	_, foreign, err := p.EnsureDot(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	e := harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Modality: api.Text, Role: api.User, Text: "origin"}
	origin, err := p.AppendEvent(ctx, e, 0)
	if err != nil || origin.Seq != 1 {
		t.Fatal(origin, err)
	}
	if _, err := p.AppendEvent(ctx, e, 0); err != nil {
		t.Fatal("stable retry", err)
	}
	e.Text = "changed"
	if _, err := p.AppendEvent(ctx, e, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted changed retry", err)
	}
	competing := e
	competing.ID = newID()
	if err := p.Append(ctx, competing, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted stale head", err)
	}
	competing.Owner = other
	if err := p.Append(ctx, competing, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("accepted foreign owner", err)
	}
	for i := range failures {
		wg.Add(1)
		go func() {
			defer wg.Done()
			candidate := e
			candidate.ID = newID()
			failures[i] = p.Append(ctx, candidate, 1)
		}()
	}
	wg.Wait()
	winners := 0
	for _, err := range failures {
		if err == nil {
			winners++
		} else if !errors.Is(err, api.ErrConflict) {
			t.Fatal("unexpected concurrent append error", err)
		}
	}
	if winners != 1 {
		t.Fatalf("expected one successful append, got %d", winners)
	}
	history, err := p.History(ctx, o, s.ID, 1, 1)
	if err != nil || len(history) != 1 || history[0].Seq != 2 {
		t.Fatal("history cursor", history, err)
	}
	s.LastSeq = history[0].Seq
	task, err := harness.Spawn(s, origin, newID())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.CreateTask(ctx, task); err != nil {
		t.Fatal("spawn from committed event", err)
	}
	task.ID, task.SpawnedFromEventID = newID(), newID()
	if err := p.CreateTask(ctx, task); !errors.Is(err, ErrNotFound) {
		t.Fatal("accepted missing origin", err)
	}
	task.SpawnedFromEventID, task.ParentSessionID = origin.ID, foreign.ID
	if err := p.CreateTask(ctx, task); !errors.Is(err, ErrNotFound) {
		t.Fatal("accepted foreign parent", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO sessions(dot_id,kind,agent_id) VALUES($1,'PRIMARY_DOT','dot-default')", s.DotID); !errors.Is(pgError(err), api.ErrConflict) {
		t.Fatal("database accepted a duplicate primary", err)
	}
	tool := harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.Tool, Modality: api.ToolUse, Tool: []byte(`{"result":1e3}`)}
	if err := p.Append(ctx, tool, 2); err != nil {
		t.Fatal("append tool result", err)
	}
	if err := p.Append(ctx, tool, 2); err != nil {
		t.Fatal("stable retry after JSONB numeric normalization", err)
	}
	call := harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.AudioCall,
		Call: &harness.CallTurn{CallID: newID(), TurnID: "turn-1"}, Text: "hello"}
	if err := p.Append(ctx, call, 3); err != nil {
		t.Fatal("append final call turn", err)
	}
	call.ID = newID()
	if err := p.Append(ctx, call, 4); !errors.Is(err, api.ErrConflict) {
		t.Fatal("duplicate final call turn", err)
	}
	for _, stmt := range []string{
		"UPDATE session_events SET text_content='changed' WHERE session_id=$1",
		"DELETE FROM session_events WHERE session_id=$1",
		"DELETE FROM sessions WHERE id=$1",
		"UPDATE sessions SET status='ARCHIVED' WHERE id=$1",
		"UPDATE sessions SET latest_summary_event_id=(SELECT id FROM session_events WHERE session_id=$1 LIMIT 1) WHERE id=$1",
	} {
		if _, err := db.ExecContext(ctx, stmt, s.ID); err == nil {
			t.Fatal("database allowed invariant violation", stmt)
		}
	}
}

func TestPostgresArtifactAndVectorMetadata(t *testing.T) {
	db := postgresTestPool(t)
	p := NewPostgres(db)
	ctx := context.Background()
	o := api.Scope{TenantID: "pg-artifact", UserID: newID()}
	dot, primary, err := p.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	id := newID()
	r := artifacts.Record{ObjectKey: "objects/" + id, Reference: artifacts.Reference{ID: id, URI: artifacts.URI(id), MediaInfo: artifacts.MediaInfo{Width: 320, Height: 240, DurationMS: 1500}, MIME: "video/mp4", Size: 12, LineCount: 1, SHA256: strings.Repeat("a", 64)}}
	for i := 0; i < 2; i++ {
		if err := p.Register(ctx, o, primary.ID, r); err != nil {
			t.Fatal("register", err)
		}
	}
	if got, err := p.Lookup(ctx, o, primary.ID, id); got != r || err != nil {
		t.Fatal(got, err)
	}
	if _, err := p.Lookup(ctx, o, task.ID, id); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatal("same-owner cross-session artifact lookup", err)
	}
	foreign := api.Scope{TenantID: "pg-artifact-other", UserID: o.UserID}
	if _, err := p.Lookup(ctx, foreign, primary.ID, id); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatal("cross-tenant artifact lookup", err)
	}
	r.Size++
	if err := p.Register(ctx, o, primary.ID, r); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mutable artifact", err)
	}
	fact := harness.Memory{ID: newID(), Owner: o, DotID: dot.ID, Scope: harness.UserGlobal, Fact: "one"}
	if err := p.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	var dims int
	err = db.QueryRowContext(ctx, "UPDATE memories SET embedding='[1,2,3]' WHERE id=$1 RETURNING vector_dims(embedding)", fact.ID).Scan(&dims)
	if err != nil || dims != 3 {
		t.Fatal("pgvector", dims, err)
	}
	fact.Fact = "two"
	if err := p.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	var cleared bool
	if err := db.QueryRowContext(ctx, "SELECT embedding IS NULL FROM memories WHERE id=$1", fact.ID).Scan(&cleared); err != nil || !cleared {
		t.Fatal("stale embedding", err)
	}
}

func TestPostgresAdmissionAcrossPoolsAndDisconnect(t *testing.T) {
	first := NewPostgresAdmission(postgresTestPool(t))
	second := NewPostgresAdmission(postgresTestPool(t))
	second.locks.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "pg-admission", UserID: newID()}
	sid := newID()
	err := first.WithSessionWrite(ctx, o, sid, func(held context.Context) error {
		wait, stop := context.WithTimeout(held, 180*time.Millisecond)
		defer stop()
		err := second.WithSessionWrite(wait, o, sid, func(context.Context) error {
			return errors.New("second writer entered a held session")
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting writer error = %v", err)
		}
		if err := second.WithSessionWrite(held, o, newID(), func(context.Context) error { return nil }); err != nil {
			t.Fatal("unrelated lock blocked", err)
		}
		// Terminate only the backend holding this test's randomly scoped key.
		var terminated bool
		err = second.locks.QueryRowContext(held, `SELECT pg_terminate_backend(pid)
			FROM pg_locks WHERE locktype='advisory' AND granted AND objsubid=1
			AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
			AND ((classid::bigint << 32) | objid::bigint)=$1::bigint`, pgWriteKey(o, sid)).Scan(&terminated)
		if err != nil || !terminated {
			t.Fatal("terminate holder", terminated, err)
		}
		<-held.Done()
		return context.Cause(held)
	})
	if !errors.Is(err, ErrSessionWriteLost) {
		t.Fatal("expected ownership loss", err)
	}
	if err := second.WithSessionWrite(ctx, o, sid, func(context.Context) error { return nil }); err != nil {
		t.Fatal("lock leaked", err)
	}
}
