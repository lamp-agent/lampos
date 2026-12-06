package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/outbox"
)

func (s *service) initOutbox(ctx context.Context, logger *slog.Logger) error {
	if !s.roles.Harness {
		return nil
	}
	var q outbox.Store
	switch {
	case s.config.Storage.Driver == "postgres":
		// A missing or disabled trigger would otherwise let a run commit
		// without its notification, even if a separate service dispatches it.
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var installed bool
		if err := s.db.QueryRowContext(probe, `SELECT EXISTS(
		    SELECT 1 FROM pg_trigger WHERE tgrelid='agent_runs'::regclass
		      AND tgname='run_outbox' AND tgenabled IN ('O','A'))
			AND EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='outbox_events'::regclass
		      AND tgname='bind_outbox_trace' AND tgenabled IN ('O','A'))`).Scan(&installed); err != nil {
			return fmt.Errorf("check transactional outbox trigger: %w", err)
		}
		if !installed {
			return errors.New("transactional outbox requires the enabled run_outbox and bind_outbox_trace triggers through migration 0014")
		}
		return nil // PostgreSQL delivery belongs to the scheduler host.
	case s.config.Storage.Driver == "memory":
		if !s.roles.Gateway || len(s.config.TenantApps) == 0 {
			return nil
		}
		memory, ok := s.runs.(*store.Memory)
		if !ok {
			return errors.New("outbox requires the local development run store")
		}
		queue := &outbox.Memory{}
		memory.SetWebhookCapture(func(e wire.Event) {
			if e.TrafficClass == traffic.DrillShadow {
				queue.Enqueue("", e)
				return
			}
			// This registry is in memory, isolated from the run store lock.
			url, _, on, _ := s.outboxDestination(context.Background(), e.AppID)
			if on {
				queue.Enqueue(url, e)
			}
		})
		q = queue
	default:
		return nil
	}
	d, err := outbox.New(q, s.outboxDestination, nil, outbox.Config{MaxAttempts: s.config.Scheduler.OutboxAttempts}, logger)
	if err != nil {
		return err
	}
	worker, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); d.Run(worker) }()
	s.stopOutbox = func() { stop(); <-done }
	return nil
}
