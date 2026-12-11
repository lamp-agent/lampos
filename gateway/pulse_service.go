package gateway

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/scheduler"
)

func (s *service) initPulses(ctx context.Context, log *slog.Logger) error {
	if s.config.SchedulerURL != "" {
		newClient := func(role string) (*client.Client, error) {
			auth := s.config.authorities[role]
			if auth == nil {
				return nil, errors.New("missing scheduler RPC signer")
			}
			return client.New(s.config.SchedulerURL, func() (string, error) { return auth.MintWorkload(identity.Scheduler) }, telemetry.Transport(nil))
		}
		if s.roles.Gateway {
			c, err := newClient(identity.Gateway)
			if err != nil {
				return err
			}
			s.pulse = c
		}
		if s.roles.Harness {
			c, err := newClient(identity.Runtime)
			if err != nil {
				return err
			}
			s.runtimePulse = c
		}
		return nil
	}
	if !s.roles.Gateway || !s.roles.Harness {
		return nil
	}
	if s.config.Storage.Driver == "memory" {
		s.pulse = newMemPulseControl(s.repo)
		return nil
	}
	if s.config.Storage.Driver != "postgres" {
		return nil
	}
	host, err := scheduler.Open(ctx, s.db, s.cache, s.config.Scheduler, log)
	if err != nil {
		return err
	}
	s.pulse, s.runtimePulse = host.Control, host.Control
	s.pulseHost = host
	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); host.Run(work, os.Getenv("LAMP_POSTGRES_DSN")) }()
	s.stopPulses = func() { stop(); <-done; _ = host.Close() }
	return nil
}
func (s *service) subscribeReady(ctx context.Context) {
	if !s.roles.Harness || s.cache == nil || s.kernel == nil || s.kernel.Scheduler() == nil {
		return
	}
	work, stop := context.WithCancel(ctx)
	sub := s.cache.Subscribe(work, scheduler.ReadyChannel)
	done := make(chan struct{})
	go func() {
		defer close(done)
		messages := sub.Channel()
		for {
			select {
			case <-work.Done():
				return
			case msg, ok := <-messages:
				if !ok {
					return
				}
				if msg.Payload == "1" {
					s.kernel.Scheduler().Wake()
				}
			}
		}
	}()
	s.stopReadySubscription = func() { stop(); _ = sub.Close(); <-done }
}
