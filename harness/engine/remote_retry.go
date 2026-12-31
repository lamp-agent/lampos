package engine

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// RemoteFailures already travels with the checkpoint. Count unsuccessful
// contacts independently of the backoff exponent and of crash takeovers.
func (s *runStep) remoteFailureLimit() uint8 {
	if n := s.h.cfg.MaxRemoteFailures; n != 0 {
		return n
	}
	return 60
}

func (s *runStep) lastRemoteFailure() bool {
	return s.c.RemoteFailures >= s.remoteFailureLimit()-1
}

func (s *runStep) stopRemoteRetries(ctx context.Context, unresolved bool) error {
	s.c.RemoteFailures = max(s.c.RemoteFailures, s.remoteFailureLimit())
	code := "remote_retry_limit"
	if unresolved {
		code = "prior tool outcome requires reconciliation"
	}
	// The operation may already have committed elsewhere. Do not advertise
	// retryability for a new run after the automatic retry budget runs out.
	return s.failWithFault(ctx, fault.ToolRetryLimit(api.ErrUnavailable), code)
}

func (s *runStep) waitRemoteRetry(ctx context.Context, job string) error {
	if s.lastRemoteFailure() {
		// A lost response to a pinned action leaves the outcome unknown.
		// Acknowledge it through the existing reject-only recovery path.
		// A disconnected host may also prevent processing an earlier
		// decision. Do not create a fresh interaction on every recovery.
		mutation := s.c.ToolIntent != nil && s.c.ToolIntent.Class != api.ReadOnly
		if mutation && s.c.Decision == nil && s.c.CodeJobIndex == 0 &&
			s.c.NextCall >= 0 && s.c.NextCall < len(s.c.Calls) && !s.proactive() {
			s.c.RemoteFailures = max(s.c.RemoteFailures, s.remoteFailureLimit())
			return errToolOutcomeUnknown
		}
		return s.stopRemoteRetries(ctx, mutation)
	}
	delay := min(time.Second<<min(s.c.RemoteFailures, 6), time.Minute)
	s.c.RemoteFailures++
	return s.remoteWake(ctx, job, delay)
}
