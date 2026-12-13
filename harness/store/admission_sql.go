package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
)

var ErrSessionWriteLost = errors.New("session write lock lost")
var ErrSessionWriteCapacity = errors.New("session write connection wait limit reached")

type lockQueries struct {
	acquire, release, owns string
}

func discardWriteConn(conn *sql.Conn) {
	// database/sql discards the physical connection on ErrBadConn. It must
	// never be returned to the idle pool with uncertain ownership.
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func (a *PostgresAdmission) acquireWrite(ctx context.Context, key any, queries lockQueries) (*sql.Conn, error) {
	delay := 10 * time.Millisecond
	for {
		conn, err := a.borrow(ctx)
		if err != nil {
			return nil, fmt.Errorf("open session write lock connection: %w", err)
		}
		var got sql.NullInt64
		if err := conn.QueryRowContext(ctx, queries.acquire, key).Scan(&got); err != nil {
			// The server may have granted the lock before the error reached us.
			discardWriteConn(conn)
			_ = conn.Close()
			return nil, errors.Join(fmt.Errorf("acquire session write lock: %w", err), ctx.Err())
		}
		if got.Valid && got.Int64 == 1 {
			return conn, nil
		}
		if !got.Valid || got.Int64 != 0 {
			discardWriteConn(conn)
			_ = conn.Close()
			return nil, errors.New("database could not acquire session write lock")
		}
		// A waiter on a busy tenant must leave this connection available for
		// unrelated sessions. Only the winning run pins its physical connection.
		if err := conn.Close(); err != nil {
			return nil, fmt.Errorf("return session write lock connection: %w", err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 200*time.Millisecond)
	}
}

func releaseWrite(conn *sql.Conn, key any, queries lockQueries) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var released sql.NullInt64
	if err := conn.QueryRowContext(ctx, queries.release, key).Scan(&released); err != nil {
		return fmt.Errorf("%w: release session write lock: %w", ErrSessionWriteLost, err)
	}
	if !released.Valid || released.Int64 != 1 {
		return fmt.Errorf("%w: release could not confirm ownership", ErrSessionWriteLost)
	}
	return nil
}

func monitorWrite(ctx context.Context, conn *sql.Conn, key any, queries lockQueries, stop, done chan struct{}, cancel context.CancelCauseFunc) {
	defer close(done)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-tick.C:
			// A disconnected holder must cancel model/tool work. Use a bounded
			// probe independent of cancellation so a normal callback exit
			// does not itself close an otherwise healthy database connection.
			probe, end := context.WithTimeout(context.Background(), 2*time.Second)
			var owned sql.NullInt64
			err := conn.QueryRowContext(probe, queries.owns, key).Scan(&owned)
			end()
			if err != nil {
				cancel(fmt.Errorf("%w: ownership probe: %w", ErrSessionWriteLost, err))
				return
			}
			if !owned.Valid || owned.Int64 != 1 {
				cancel(ErrSessionWriteLost)
				return
			}
		}
	}
}

func (a *PostgresAdmission) withSQLAdmission(ctx context.Context, owner api.Scope, id string, key any, queries lockQueries, fn func(context.Context) error) (err error) {
	if err := validateWrite(ctx, owner, id, fn); err != nil {
		return err
	}
	if a.locks == nil {
		return fmt.Errorf("%w: missing dedicated admission pool", api.ErrInvalid)
	}
	conn, err := a.acquireWrite(ctx, key, queries)
	if err != nil {
		return err
	}
	defer conn.Close()

	run, cancel := context.WithCancelCause(ctx)
	stop, done := make(chan struct{}), make(chan struct{})
	go monitorWrite(run, conn, key, queries, stop, done, cancel)
	defer func() {
		close(stop)
		<-done
		cause := context.Cause(run)
		cancel(nil)
		releaseErr := releaseWrite(conn, key, queries)
		if releaseErr != nil || errors.Is(cause, ErrSessionWriteLost) {
			discardWriteConn(conn)
		}
		err = errors.Join(err, cause, releaseErr)
	}()
	if err := run.Err(); err != nil {
		return err
	}
	return fn(run)
}
