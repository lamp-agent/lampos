package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

type PostgresAdmission struct {
	locks *sql.DB
}

// Each winning writer pins a physical connection. Use a dedicated pool on
// the same writable PostgreSQL server and database as the event repository.
func NewPostgresAdmission(locks *sql.DB) *PostgresAdmission {
	return &PostgresAdmission{locks: locks}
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
	return withSQLAdmission(ctx, a.locks, owner, id, pgWriteKey(owner, id), pgLockQueries, fn)
}
