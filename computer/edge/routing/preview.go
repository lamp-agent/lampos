package routing

import (
	"context"
	"net"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
)

// LocalPreview selects exactly one authenticated generation. A preview URL is
// authorized independently of the run that originally announced the port.
func (r *Router) LocalPreview(ctx context.Context, at Route, q edge.PreviewStream, authorize func(context.Context, edge.PreviewStream) error) (net.Conn, error) {
	if err := traffic.RequireLive(ctx, q.Owner.TenantID, q.Owner.UserID); err != nil {
		return nil, err
	}
	if q.Validate() != nil || q.Passport == "" || authorize == nil {
		return nil, api.ErrForbidden
	}
	if !validRoute(at) || at.Gateway != r.id || q.Generation != at.Generation {
		return nil, ErrDisconnected
	}
	current, err := r.dir.Lookup(ctx, q.Owner, q.DeviceID)
	if err != nil {
		return nil, err
	}
	if current != at {
		return nil, ErrDisconnected
	}
	if err := authorize(ctx, q); err != nil {
		return nil, err
	}
	if err := r.check(ctx, q.Owner, q.DeviceID, at); err != nil {
		return nil, err
	}
	r.mu.Lock()
	ep := r.local[routeKey(q.Owner, q.DeviceID)+"/"+at.Generation]
	r.mu.Unlock()
	if ep.mount != q.MountID {
		return nil, api.ErrForbidden
	}
	ch, ok := ep.channel.(interface {
		OpenPreview(context.Context, edge.PreviewStream) (net.Conn, error)
	})
	if !ok {
		return nil, api.ErrForbidden
	}
	return ch.OpenPreview(ctx, q)
}
