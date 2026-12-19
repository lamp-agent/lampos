package store

import (
	"context"
	"database/sql"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/admission"
	"github.com/lamp-agent/lampos/harness/store/memstore"
	"github.com/lamp-agent/lampos/harness/store/pgstore"
)

func NewMemoryAdmission() *MemoryAdmission {
	return admission.NewMemoryAdmission()
}

func NewPostgresFenceAdmission(db *sql.DB) *PostgresFenceAdmission {
	return admission.NewPostgresFenceAdmission(db)
}

// A positive waitTimeout bounds acquisition only. The caller controls the
// duration of the admitted write.
func NewPostgresFenceAdmissionWithConfig(db *sql.DB, ttl, waitTimeout time.Duration) *PostgresFenceAdmission {
	return admission.NewPostgresFenceAdmissionWithConfig(db, ttl, waitTimeout)
}

// Each winning writer pins a physical connection. Use a dedicated pool on
// the same writable PostgreSQL server and database as the event repository.
func NewPostgresAdmission(locks *sql.DB) *PostgresAdmission {
	return admission.NewPostgresAdmission(locks)
}

// NewPostgresAdmissionWithTimeout caps each pool borrow only. Time spent
// waiting on the same session or running a step follows the caller's context.
func NewPostgresAdmissionWithTimeout(locks *sql.DB, waitTimeout time.Duration) *PostgresAdmission {
	return admission.NewPostgresAdmissionWithTimeout(locks, waitTimeout)
}

// OpenDrillCheckpoint creates an isolated repository, including a new catalog.
// Restoring a damaged or foreign checkpoint never mutates a serving repository.
func OpenDrillCheckpoint(ctx context.Context, c traffic.Compartment, data []byte) (*Memory, error) {
	return memstore.OpenDrillCheckpoint(ctx, c, data)
}

func NewMemory() *Memory {
	return memstore.NewMemory()
}

func NewMemoryWithRegistry(agents *registry.Memory) *Memory {
	return memstore.NewMemoryWithRegistry(agents)
}

func NewPostgres(db *sql.DB) *Postgres {
	return pgstore.NewPostgres(db)
}

// NewPostgresWithRunNotifier delivers best-effort wakeups after worker
// commits. The callback must be nonblocking and safe for concurrent use.
func NewPostgresWithRunNotifier(db *sql.DB, notify func(RunWatermark)) *Postgres {
	return pgstore.NewPostgresWithRunNotifier(db, notify)
}

// EnsurePostgresDotTx provisions or retrieves one user's Dot and primary session
// inside the caller's READ COMMITTED transaction. The caller owns the commit.
func EnsurePostgresDotTx(ctx context.Context, tx *sql.Tx, o api.Scope) (harness.Dot, harness.Session, error) {
	return pgstore.EnsurePostgresDotTx(ctx, tx, o)
}

// EnsurePostgresDotInRegionTx binds the initial region to trusted deployment
// configuration. Login and app provisioning may never move an existing owner.
func EnsurePostgresDotInRegionTx(ctx context.Context, tx *sql.Tx, o api.Scope, region string) (harness.Dot, harness.Session, error) {
	return pgstore.EnsurePostgresDotInRegionTx(ctx, tx, o, region)
}
