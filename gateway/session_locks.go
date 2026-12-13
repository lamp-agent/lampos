package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (s *service) configureSessionLocks(ctx context.Context, getenv func(string) string) error {
	cfg, err := pgpool.LockSettings(getenv)
	if err != nil {
		return err
	}
	cfg.Configure(s.lockDB)
	admission := store.NewPostgresAdmissionWithTimeout(s.lockDB, cfg.WaitTimeout)
	s.admission = admission
	s.stopLockMetrics, err = telemetry.ObserveSessionLockPool(ctx, func() (int64, int64, int64, int64) {
		stats := s.lockDB.Stats()
		return int64(stats.MaxOpenConnections), int64(stats.OpenConnections), int64(stats.InUse), admission.Waiting()
	})
	return err
}
