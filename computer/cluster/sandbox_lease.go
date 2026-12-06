package cluster

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/hands"
)

func (h *Hands) SandboxLease(ctx context.Context, owner api.Scope, action string, q wire.SandboxLeaseRequest) error {
	if h.Manager == nil {
		return hands.ErrUnavailable
	}
	return placementErr(h.Manager.SandboxLease(ctx, owner, action, q))
}
