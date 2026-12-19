package admission

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestPostgresFenceConfiguration(t *testing.T) {
	a := NewPostgresFenceAdmission(nil)
	if a.ttl != 15*time.Second || a.waitTimeout != 0 || a.Waiting() != 0 || a.WriterCapacity() != 0 {
		t.Fatalf("unexpected defaults: ttl=%v timeout=%v waiting=%d capacity=%d", a.ttl, a.waitTimeout, a.Waiting(), a.WriterCapacity())
	}
	a = NewPostgresFenceAdmissionWithConfig(nil, time.Second, 100*time.Millisecond)
	if a.ttl != time.Second || a.waitTimeout != 100*time.Millisecond {
		t.Fatal("custom lease settings ignored")
	}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	fn := func(context.Context) error { return errors.New("entered without a database") }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := a.WithSessionWrite(ctx, owner, "s", fn); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled writer", err)
	}
	if err := a.WithSessionWrite(context.Background(), owner, "s", fn); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("missing pool", err)
	}
}

func TestPostgresFenceCancellationAndLostHolder(t *testing.T) {
	db := postgresTestPool(t)
	a := NewPostgresFenceAdmissionWithConfig(db, 300*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "pg-fence", UserID: contracts.NewID()}
	sid := contracts.NewID()
	request, stop := context.WithCancel(ctx)
	defer stop()
	failed := errors.New("callback failed")
	err := a.WithSessionWrite(request, owner, sid, func(context.Context) error {
		stop()
		return failed
	})
	if !errors.Is(err, failed) || !errors.Is(err, context.Canceled) || errors.Is(err, contracts.ErrSessionWriteLost) {
		t.Fatal("canceled writer", err)
	}
	// A canceled request must still release its row. The next writer then
	// loses its row while active and must observe the loss on renewal.
	err = a.WithSessionWrite(ctx, owner, sid, func(run context.Context) error {
		var epoch int64
		if err := db.QueryRowContext(run, `DELETE FROM session_write_fences
			WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3 RETURNING fence_epoch`,
			owner.TenantID, owner.UserID, sid).Scan(&epoch); err != nil || epoch != 1 {
			t.Fatalf("expected fresh fence, got epoch=%d err=%v", epoch, err)
		}
		<-run.Done()
		if !errors.Is(context.Cause(run), contracts.ErrSessionWriteLost) {
			t.Fatal("lost holder cause", context.Cause(run))
		}
		return run.Err()
	})
	if !errors.Is(err, contracts.ErrSessionWriteLost) {
		t.Fatal("lost holder result", err)
	}
}

func TestPostgresFenceSameSessionExclusionAndPreemption(t *testing.T) {
	db := postgresTestPool(t)
	db.SetMaxOpenConns(1)
	const ttl = 300 * time.Millisecond
	first := NewPostgresFenceAdmissionWithConfig(db, ttl, 0)
	second := NewPostgresFenceAdmission(postgresTestPool(t))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "pg-fence", UserID: contracts.NewID()}
	sid := contracts.NewID()
	epoch := func() int64 {
		t.Helper()
		var value int64
		if err := second.db.QueryRowContext(ctx, `SELECT fence_epoch FROM session_write_fences
			WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3`, owner.TenantID, owner.UserID, sid).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	started := make(chan context.Context, 1)
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	done := make(chan error, 1)
	go func() {
		done <- first.WithSessionWrite(ctx, owner, sid, func(run context.Context) error {
			started <- run
			<-hold
			return nil
		})
	}()
	var old context.Context
	select {
	case old = <-started:
	case err := <-done:
		t.Fatal("first admission", err)
	}
	if got := epoch(); got != 1 {
		t.Fatal("initial epoch", got)
	}
	// The first writer must renew throughout a wait longer than its TTL.
	wait, stop := context.WithTimeout(ctx, 2*ttl)
	defer stop()
	err := second.WithSessionWrite(wait, owner, sid, func(context.Context) error {
		return errors.New("entered during a healthy writer's lease")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("same-session wait", err)
	}

	// Starve only the first replica's renewal queries. The second replica
	// must take over the expired row, and the old release cannot remove it.
	blocker, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	err = second.WithSessionWrite(ctx, owner, sid, func(context.Context) error {
		if got := epoch(); got != 2 {
			t.Fatal("takeover epoch", got)
		}
		<-old.Done()
		if !errors.Is(context.Cause(old), contracts.ErrSessionWriteLost) {
			t.Fatal("stale callback cause", context.Cause(old))
		}
		if err := blocker.Rollback(); err != nil {
			t.Fatal(err)
		}
		release()
		if err := <-done; !errors.Is(err, contracts.ErrSessionWriteLost) {
			t.Fatal("stale writer result", err)
		}
		if got := epoch(); got != 2 {
			t.Fatal("stale release changed the winner", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.WithSessionWrite(ctx, owner, sid, func(context.Context) error {
		if got := epoch(); got != 1 {
			t.Fatal("clean release left a row", got)
		}
		return nil
	}); err != nil {
		t.Fatal("reacquire", err)
	}
}

func TestPostgresFenceScalesBeyondConnectionPool(t *testing.T) {
	db := postgresTestPool(t)
	db.SetMaxOpenConns(6)
	a := NewPostgresFenceAdmission(db)
	owner := api.Scope{TenantID: "pg-fence-scale", UserID: contracts.NewID()}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const writers = 64
	entered := make(chan struct{}, writers)
	done := make(chan error, writers)
	hold := make(chan struct{})
	var active atomic.Int32
	for i := range writers {
		go func() {
			done <- a.WithSessionWrite(ctx, owner, fmt.Sprintf("session-%d", i), func(run context.Context) error {
				active.Add(1)
				defer active.Add(-1)
				entered <- struct{}{}
				select {
				case <-hold:
					return nil
				case <-run.Done():
					return context.Cause(run)
				}
			})
		}()
	}
	for i := range writers {
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("writer exited before barrier at %d/%d: %v", i, writers, err)
		case <-ctx.Done():
			t.Fatalf("only %d/%d concurrent writers: %v", i, writers, ctx.Err())
		}
	}
	time.Sleep(150 * time.Millisecond)
	if got := active.Load(); got != writers || a.Waiting() != 0 || db.Stats().InUse != 0 {
		t.Fatalf("active=%d waiting=%d in_use=%d", got, a.Waiting(), db.Stats().InUse)
	}
	close(hold)
	for range writers {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
