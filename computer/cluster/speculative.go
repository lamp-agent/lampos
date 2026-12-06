package cluster

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/hands"
)

func (h *Hands) WakeSpeculatively(ctx context.Context, owner api.Scope, ttl time.Duration) (bool, error) {
	if h.Manager == nil {
		return false, hands.ErrUnavailable
	}
	return h.Manager.WakeSpeculatively(ctx, owner, ttl)
}
