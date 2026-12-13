package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ObserveSessionLockPool samples the process's dedicated session lock pool at
// scrape time. Unregister before closing the pool. The snapshot must not issue
// SQL or wait for a free connection.
func ObserveSessionLockPool(ctx context.Context, snapshot func() (limit, open, inUse, waiting int64)) (func(), error) {
	m := currentMetrics(ctx)
	if m == nil {
		return func() {}, nil
	}
	meter := m.provider.Meter("github.com/lamp-agent/lampos/pkg/telemetry")
	gauge, err := meter.Int64ObservableGauge("lamp_pg_lock_pool_connections",
		metric.WithDescription("Session lock pool capacity, open and borrowed connections, and pending borrowers"))
	if err != nil {
		return nil, err
	}
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		limit, open, inUse, waiting := snapshot()
		observe := func(state string, count int64) {
			o.ObserveInt64(gauge, count, metric.WithAttributes(attribute.String("state", state)))
		}
		observe("limit", limit)
		observe("open", open)
		observe("in_use", inUse)
		observe("waiting", waiting)
		return nil
	}, gauge)
	if err != nil {
		return nil, err
	}
	return func() { _ = reg.Unregister() }, nil
}

func RecordSessionLockAcquire(ctx context.Context, elapsed time.Duration, rejected bool) {
	if m := currentMetrics(ctx); m != nil && elapsed >= 0 {
		m.lockAcquire.Record(ctx, float64(elapsed)/float64(time.Millisecond))
		if rejected {
			m.lockRejected.Add(ctx, 1)
		}
	}
}
