package durable_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/durable"
	"github.com/lamp-agent/lampos/harness/store"
)

type observedLeaseWrites struct {
	*store.Memory
	writes atomic.Int32
	hints  atomic.Int32
}

func (s *observedLeaseWrites) RenewRunLease(ctx context.Context, r store.Run, ttl time.Duration) error {
	if s.writes.Add(1) == 2 {
		return store.ErrStaleLeaseFence
	}
	return s.Memory.RenewRunLease(ctx, r, ttl)
}

func (s *observedLeaseWrites) Heartbeat(ctx context.Context, _ store.Run, _ time.Duration) error {
	if s.hints.Add(1)%2 == 0 {
		// Even a stalled cache must not hold up the database renewal.
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func TestAdvisoryLivenessReducesWritesButCannotOutvoteSQL(t *testing.T) {
	db, _ := seed(t)
	s := &observedLeaseWrites{Memory: db}
	ended := make(chan error, 1)
	_, cancel, done := start(t, durable.Config{
		Store: s, Liveness: s, MaxWorkers: 1,
		LeaseTTL: 600 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
			<-ctx.Done()
			ended <- context.Cause(ctx)
			return r, ctx.Err()
		},
	})
	err := receive(t, ended)
	cancel()
	receive(t, done)
	if !errors.Is(err, store.ErrStaleLeaseFence) || s.writes.Load() != 2 || s.hints.Load() < 6 {
		t.Fatalf("cause=%v authoritative renewals=%d advisory hints=%d", err, s.writes.Load(), s.hints.Load())
	}
}
