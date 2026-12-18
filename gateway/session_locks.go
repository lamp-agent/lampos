package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (s *service) configureSessionLocks(ctx context.Context, getenv func(string) string) error {
	cfg, err := pgpool.LockSettings(getenv)
	if err != nil {
		return err
	}
	// An explicit connection budget retains the advisory-lock contract,
	// including its capacity limit and borrow timeout.
	var waiting func() int64
	if s.db != nil && getenv("LAMP_PG_LOCK_POOL_BUDGET") == "" && getenv("LAMP_SESSION_LOCK_MODE") != "advisory_conn" {
		// A killed worker leaves both leases behind. Respect a shorter
		// recovery interval while keeping the 25 ms renewal floor at TTL/3.
		var fences *store.PostgresFenceAdmission
		if ttl := s.config.Durable.LeaseTTL; ttl > 0 && ttl < store.DefaultSessionWriteFenceTTL {
			fences = store.NewPostgresFenceAdmissionWithConfig(s.db, max(ttl, 3*25*time.Millisecond), 0)
		} else {
			fences = store.NewPostgresFenceAdmission(s.db)
		}
		s.admission, waiting = fences, fences.Waiting
	} else {
		if s.lockDB == nil {
			return errors.New("advisory session admission requires a direct PostgreSQL pool")
		}
		locks := store.NewPostgresAdmissionWithTimeout(s.lockDB, cfg.WaitTimeout)
		s.admission, waiting = locks, locks.Waiting
	}
	if s.lockDB == nil {
		return nil
	}
	cfg.Configure(s.lockDB)
	s.stopLockMetrics, err = telemetry.ObserveSessionLockPool(ctx, func() (int64, int64, int64, int64) {
		stats := s.lockDB.Stats()
		return int64(stats.MaxOpenConnections), int64(stats.OpenConnections), int64(stats.InUse), waiting()
	})
	return err
}
