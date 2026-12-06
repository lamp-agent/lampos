package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func (s *service) cancelInteractiveRun(ctx context.Context, owner api.Scope, id string, clearQueue bool) (store.Run, error) {
	if s.runs == nil {
		return store.Run{}, errWorkbenchUnavailable
	}
	r, err := s.runs.CancelTurn(ctx, owner, id, clearQueue)
	if err == nil && s.kernel != nil && s.kernel.Scheduler() != nil {
		s.kernel.Scheduler().InterruptRun(r)
	}
	return r, err
}
