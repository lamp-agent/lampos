package storage

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestBusinessCanaryWatchRotation(t *testing.T) {
	s := NewPostgres(nil)
	replicas := []*Postgres{s, s.WithToolReplayPolicy("")}
	busy := []subject{{agent: "first"}, {agent: "second"}, {agent: "third"}}
	for i := range 12 {
		if got := replicas[i%len(replicas)].nextWatchWait(busy); got.agent != busy[i%len(busy)].agent {
			t.Fatal("a long-held lock starved another Agent", got.agent)
		}
	}
}

func TestBusinessCanaryWatchUnderAdmissions(t *testing.T) {
	f := readyBusinessCanary(t)
	f.admitCandidate(t, "pending", true)
	f.exec("UPDATE evolution_campaigns SET updated_at=now()-interval '1 second'")
	ctx := t.Context()
	// Keep the admission's shared row lock while Watch performs its entire
	// non-blocking pass. End it on the server when an exclusive waiter is
	// actually queued, without relying on scheduling two goroutines in 50 ms.
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(ctx, "ROLLBACK")
	if _, err = conn.ExecContext(ctx, "SELECT FROM agent_definitions WHERE id=$1 FOR SHARE", f.a.agent); err != nil {
		t.Fatal(err)
	}
	// A reader that stays busy past the budget cannot stall this sweep.
	watch := func() error {
		deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, err := f.storage.Watch(deadline)
		return err
	}
	if err := watch(); err != nil {
		t.Fatal("watcher exceeded its own lock budget", err)
	}
	closed := func(want bool) {
		t.Helper()
		var got bool
		err := f.db.QueryRowContext(ctx, "SELECT enrollment_closed_at IS NOT NULL FROM evolution_campaigns").Scan(&got)
		if err != nil || got != want {
			t.Fatalf("closed=%t, want %t, %v", got, want, err)
		}
	}
	closed(false)

	done := make(chan error, 1)
	go func() { done <- watch() }()
	_, err = conn.ExecContext(ctx, `DO $$ BEGIN
		FOR n IN 1..1000 LOOP
			IF EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))) THEN
				RETURN;
			END IF;
			PERFORM pg_sleep(0.001);
		END LOOP;
		RAISE EXCEPTION 'business watcher never joined the lock queue';
	END $$; COMMIT`)
	if watchErr := <-done; watchErr != nil || err != nil {
		t.Fatal("watch did not obtain the released definition", err, watchErr)
	}
	closed(true)
}

func TestBusinessCanaryWatchLockScope(t *testing.T) {
	f := readyBusinessCanary(t)
	f.exec("UPDATE evolution_campaigns SET updated_at=now()-interval '1 second'")
	ctx := t.Context()
	var v subject
	if err := f.db.QueryRowContext(ctx, "SELECT id,agent_id,user_id FROM evolution_campaigns").Scan(&v.id, &v.agent, &v.user); err != nil {
		t.Fatal(err)
	}
	begin := func() *sql.Tx {
		t.Helper()
		tx, err := f.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}
	var active int
	var policy []byte
	holder := begin()
	defer holder.Rollback()
	if _, err := holder.ExecContext(ctx, "SET LOCAL statement_timeout = '2s'"); err != nil {
		t.Fatal(err)
	}
	if err := lockWatchDefinition(ctx, holder, v, true, &active, &policy); err != nil {
		t.Fatal(err)
	}
	var restored bool
	if err := holder.QueryRowContext(ctx, "SELECT setting::int=2000 FROM pg_settings WHERE name='statement_timeout'").Scan(&restored); err != nil || !restored {
		t.Fatal("row-lock budget leaked into the decision", err)
	}
	replica := begin()
	defer replica.Rollback()
	if err := lockWatchDefinition(ctx, replica, v, true, &active, &policy); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("second replica entered the same queue", err)
	}
	// A failed statement would abort the transaction. A replica denied
	// the transaction-scoped advisory lock must never get that far.
	if _, err := replica.ExecContext(ctx, "SELECT 1"); err != nil {
		t.Fatal("second replica waited behind the first", err)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ limit, want string }{{"0", "50ms"}, {"2s", "50ms"}, {"40ms", "40ms"}} {
		_, err := replica.ExecContext(ctx, "SELECT set_config('statement_timeout',$1,true)", tc.limit)
		if err != nil {
			t.Fatal(err)
		}
		restore, err := reserveWatchWait(ctx, replica, v)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		if err := replica.QueryRowContext(ctx, "SHOW statement_timeout").Scan(&got); err != nil || got != tc.want {
			t.Fatalf("statement timeout %s, want %s: %v", got, tc.want, err)
		}
		if restore != nil {
			if err := restore(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
