package hands

import (
	"context"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type clusterSnapshots interface {
	WorkspaceSnapshot(context.Context, api.Scope, wire.SnapshotRequest, func(context.Context) error) (wire.SnapshotResult, error)
}
type localSnapshots interface {
	WorkspaceSnapshot(context.Context, Resource, wire.SnapshotRequest) (wire.SnapshotResult, error)
}

func (s *Service) workspaceSnapshot(w http.ResponseWriter, r *http.Request, id requestIdentity) {
	var q wire.SnapshotRequest
	if !decode(w, r, &q) {
		return
	}
	if err := q.Validate(); err != nil {
		respond(w, nil, err)
		return
	}
	if !id.checkSession(w, q.SessionID) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) {
		return
	}
	ctx := r.Context()
	check := func(context.Context) error { return nil }
	if id.authority != nil {
		if id.caller == identity.Runtime {
			if q.Action != "capture" {
				respond(w, nil, api.ErrForbidden)
				return
			}
			if !id.allow(w, wire.SnapshotScope) {
				return
			}
			check = func(c context.Context) error { return id.check(c, id.owner, *id.agent.Act) }
		} else if !id.allowMaintenance(ctx, w, wire.ManualSnapshotScope(q)) {
			return
		} else {
			check = func(c context.Context) error { return id.verifyControl(c, wire.ManualSnapshotScope(q)) }
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Unix(id.agent.ExpiresAt, 0))
		defer cancel()
		checked, stop := context.WithCancelCause(ctx)
		ctx = checked
		done := make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(time.Second)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					probe, end := context.WithTimeout(ctx, 2*time.Second)
					err := check(probe)
					end()
					if err != nil {
						stop(err)
						return
					}
				}
			}
		}()
		defer func() { stop(nil); <-done }()
	}
	if s.cfg.Cluster != nil {
		c, ok := s.cfg.Cluster.(clusterSnapshots)
		if !ok {
			respond(w, nil, ErrUnavailable)
			return
		}
		out, err := c.WorkspaceSnapshot(ctx, id.owner, q, check)
		respond(w, out, err)
		return
	}
	driver, ok := s.driver.(localSnapshots)
	if !ok {
		respond(w, nil, ErrUnavailable)
		return
	}
	d, done, err := s.lockDesktop(ctx, id.owner)
	if err != nil {
		respond(w, nil, err)
		return
	}
	defer done()
	if (q.Action == "restore" || q.Action == "clone") && (s.hasDesktopLease(d.ref) || s.hasRunReference(d.ref)) {
		respond(w, nil, api.ErrConflict)
		return
	}
	if err = s.ensure(ctx, d); err != nil {
		respond(w, nil, err)
		return
	}
	if err = check(ctx); err != nil {
		respond(w, nil, err)
		return
	}
	out, err := localResult(ctx, s.local, "workspace_snapshot", func(ctx context.Context) (wire.SnapshotResult, error) { return driver.WorkspaceSnapshot(ctx, d.ref, q) })
	respond(w, out, err)
}
