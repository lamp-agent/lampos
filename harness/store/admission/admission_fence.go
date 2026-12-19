package admission

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const DefaultSessionWriteFenceTTL = 15 * time.Second

// PostgresFenceAdmission serializes a session's writers using short statements
// on the repository pool. No connection is retained while the writer runs.
type PostgresFenceAdmission struct {
	db          *sql.DB
	ttl         time.Duration
	waitTimeout time.Duration
	waiting     atomic.Int64
}

func NewPostgresFenceAdmission(db *sql.DB) *PostgresFenceAdmission {
	return NewPostgresFenceAdmissionWithConfig(db, 0, 0)
}

// A positive waitTimeout bounds acquisition only. The caller controls the
// duration of the admitted write.
func NewPostgresFenceAdmissionWithConfig(db *sql.DB, ttl, waitTimeout time.Duration) *PostgresFenceAdmission {
	if ttl <= 0 {
		ttl = DefaultSessionWriteFenceTTL
	}
	return &PostgresFenceAdmission{db: db, ttl: ttl, waitTimeout: waitTimeout}
}

func (a *PostgresFenceAdmission) Waiting() int64      { return a.waiting.Load() }
func (a *PostgresFenceAdmission) WriterCapacity() int { return 0 }

type sessionFence struct {
	writeKey
	holder string
	epoch  int64
}

func (a *PostgresFenceAdmission) acquire(ctx context.Context, f *sessionFence) (until time.Time, err error) {
	start := time.Now()
	a.waiting.Add(1)
	defer func() {
		a.waiting.Add(-1)
		telemetry.RecordSessionLockAcquire(ctx, time.Since(start), errors.Is(err, contracts.ErrSessionWriteCapacity))
	}()
	wait := ctx
	if a.waitTimeout > 0 {
		var cancel context.CancelFunc
		wait, cancel = context.WithTimeoutCause(ctx, a.waitTimeout, contracts.ErrSessionWriteCapacity)
		defer cancel()
	}
	for delay := 10 * time.Millisecond; ; delay = min(2*delay, 150*time.Millisecond) {
		// Starting the local deadline before the query conservatively includes
		// any time spent in transit. PostgreSQL alone decides who can acquire.
		until = time.Now().Add(a.ttl)
		err = a.db.QueryRowContext(wait, `INSERT INTO session_write_fences
			(tenant_id,user_id,session_id,holder_id,fence_epoch,acquired_at,expires_at)
			VALUES ($1,$2,$3,$4,1,clock_timestamp(),clock_timestamp()+$5::bigint*interval '1 microsecond')
			ON CONFLICT (tenant_id,user_id,session_id) DO UPDATE SET
			holder_id=EXCLUDED.holder_id, fence_epoch=session_write_fences.fence_epoch+1,
			acquired_at=clock_timestamp(), expires_at=EXCLUDED.expires_at
			WHERE session_write_fences.expires_at <= clock_timestamp()
			RETURNING fence_epoch`, f.owner.TenantID, f.owner.UserID, f.session, f.holder, a.ttl.Microseconds()).Scan(&f.epoch)
		if err == nil {
			return until, nil
		}
		if wait.Err() != nil {
			return time.Time{}, context.Cause(wait)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return time.Time{}, fmt.Errorf("acquire session write fence: %w", err)
		}
		select {
		case <-wait.Done():
			return time.Time{}, context.Cause(wait)
		case <-time.After(delay):
		}
	}
}

func (a *PostgresFenceAdmission) monitor(ctx context.Context, f sessionFence, until time.Time, cancel context.CancelCauseFunc, done chan struct{}) {
	defer close(done)
	tick := time.NewTicker(max(a.ttl/3, 25*time.Millisecond))
	defer tick.Stop()
	// Cancel the writer independently of the driver: a stalled renew can
	// take longer than its context deadline to return from ExecContext.
	expire := time.AfterFunc(time.Until(until), func() { cancel(contracts.ErrSessionWriteLost) })
	defer expire.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		probe, end := context.WithDeadline(ctx, until)
		next := time.Now().Add(a.ttl)
		result, err := a.db.ExecContext(probe, `UPDATE session_write_fences
			SET expires_at=clock_timestamp()+$6::bigint*interval '1 microsecond'
			WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3 AND holder_id=$4 AND fence_epoch=$5
			AND expires_at > clock_timestamp()`, f.owner.TenantID, f.owner.UserID, f.session, f.holder, f.epoch, a.ttl.Microseconds())
		end()
		if err != nil {
			continue
		}
		n, err := result.RowsAffected()
		if err != nil {
			continue
		}
		if n != 1 || !time.Now().Before(until) || !expire.Stop() {
			cancel(contracts.ErrSessionWriteLost)
			return
		}
		until = next
		expire.Reset(time.Until(until))
	}
}

func (a *PostgresFenceAdmission) release(f sessionFence) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := a.db.ExecContext(ctx, `DELETE FROM session_write_fences
		WHERE tenant_id=$1 AND user_id=$2 AND session_id=$3 AND holder_id=$4 AND fence_epoch=$5`,
		f.owner.TenantID, f.owner.UserID, f.session, f.holder, f.epoch)
	if err != nil {
		return fmt.Errorf("%w: release session write fence: %w", contracts.ErrSessionWriteLost, err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return contracts.ErrSessionWriteLost
	}
	return nil
}

func (a *PostgresFenceAdmission) WithSessionWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) (err error) {
	if err := validateWrite(ctx, owner, id, fn); err != nil {
		return err
	}
	if a.db == nil {
		return fmt.Errorf("%w: missing session write fence pool", api.ErrInvalid)
	}
	f := sessionFence{writeKey: writeKey{owner, id}, holder: contracts.NewID()}
	until, err := a.acquire(ctx, &f)
	if err != nil {
		return err
	}
	run, cancel := context.WithCancelCause(ctx)
	monitor, stop := context.WithCancel(run)
	done := make(chan struct{})
	go a.monitor(monitor, f, until, cancel, done)
	defer func() {
		stop()
		<-done
		cause := context.Cause(run)
		cancel(nil)
		err = errors.Join(err, cause, a.release(f))
	}()
	if err := run.Err(); err != nil {
		return err
	}
	if !time.Now().Before(until) {
		return contracts.ErrSessionWriteLost
	}
	return fn(run)
}
