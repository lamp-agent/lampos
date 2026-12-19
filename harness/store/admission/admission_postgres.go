package admission

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type PostgresAdmission struct {
	locks       *sql.DB
	waitTimeout time.Duration
	waiting     atomic.Int64
}

// Each winning writer pins a physical connection. Use a dedicated pool on
// the same writable PostgreSQL server and database as the event repository.
func NewPostgresAdmission(locks *sql.DB) *PostgresAdmission {
	return NewPostgresAdmissionWithTimeout(locks, 0)
}

// NewPostgresAdmissionWithTimeout caps each pool borrow only. Time spent
// waiting on the same session or running a step follows the caller's context.
func NewPostgresAdmissionWithTimeout(locks *sql.DB, waitTimeout time.Duration) *PostgresAdmission {
	return &PostgresAdmission{locks: locks, waitTimeout: waitTimeout}
}

// Waiting counts pending pool borrowers, including new connections being opened.
func (a *PostgresAdmission) Waiting() int64 { return a.waiting.Load() }

// WriterCapacity bounds concurrent winners. Zero follows database/sql's
// convention of no configured limit.
func (a *PostgresAdmission) WriterCapacity() int {
	if a.locks == nil {
		return 0
	}
	return a.locks.Stats().MaxOpenConnections
}

func (a *PostgresAdmission) borrow(ctx context.Context) (*sql.Conn, error) {
	wait := ctx
	if a.waitTimeout > 0 {
		var cancel context.CancelFunc
		wait, cancel = context.WithTimeoutCause(ctx, a.waitTimeout, contracts.ErrSessionWriteCapacity)
		defer cancel()
	}
	start := time.Now()
	a.waiting.Add(1)
	conn, err := a.locks.Conn(wait)
	a.waiting.Add(-1)
	if err != nil && ctx.Err() == nil && context.Cause(wait) == contracts.ErrSessionWriteCapacity {
		err = contracts.ErrSessionWriteCapacity
	}
	telemetry.RecordSessionLockAcquire(ctx, time.Since(start), err == contracts.ErrSessionWriteCapacity)
	return conn, err
}

func pgWriteKey(owner api.Scope, id string) int64 {
	data, _ := json.Marshal([4]string{"lamp/session-write/v1", owner.TenantID, owner.UserID, id})
	digest := sha256.Sum256(data)
	return int64(binary.BigEndian.Uint64(digest[:8]))
}

var pgLockQueries = lockQueries{
	acquire: "SELECT pg_try_advisory_lock($1::bigint)::integer",
	release: "SELECT pg_advisory_unlock($1::bigint)::integer",
	// The one-bigint lock form appears as two unsigned 32-bit halves with
	// objsubid=1. Observe the backend's existing lock without reentering it.
	owns: `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted
		AND pid=pg_backend_pid() AND objsubid=1 AND ((classid::bigint << 32) | objid::bigint)=$1::bigint)::integer`,
}

func (a *PostgresAdmission) WithSessionWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) error {
	return a.withSQLAdmission(ctx, owner, id, pgWriteKey(owner, id), pgLockQueries, fn)
}
