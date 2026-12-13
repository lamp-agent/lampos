package mcp

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"golang.org/x/sync/errgroup"
)

// Slots exist only for operator-provisioned (server, tenant, user) grants.
// Exactly one exchange owns a slot at a time, including pagination and pings.
// Switching Agent, session or authority never transfers server-side state.
type slot struct {
	gate       chan struct{}
	peer       *session
	caller     tools.MCPCaller
	mount      string
	defs       []providers.ToolDefinition
	idle       *time.Timer
	generation uint64
	created    time.Time
}

func (l *slot) catalog(ctx context.Context, granted map[string]toolGrant) ([]providers.ToolDefinition, error) {
	if !time.Now().Before(l.peer.freshUntil) || l.peer.revision != l.peer.catalogRevision() {
		defs, err := l.peer.list(ctx, granted)
		if err != nil {
			return nil, err
		}
		if l.peer.revision != l.peer.catalogRevision() {
			return nil, errors.New("MCP catalog changed during discovery")
		}
		l.defs = defs
	}
	return l.defs, nil
}

func (r *Registry) discard(l *slot) {
	if l.idle != nil {
		l.idle.Stop()
		l.idle = nil
		<-r.retained
	}
	if l.peer != nil {
		_ = l.peer.t.Close()
		l.peer, l.defs = nil, nil
		l.caller = tools.MCPCaller{}
		l.mount = ""
	}
}

func (r *Registry) park(l *slot) {
	if l.idle == nil {
		select {
		case r.retained <- struct{}{}:
		default:
			r.discard(l)
			return
		}
	} else {
		l.idle.Stop()
	}
	l.generation++
	generation := l.generation
	l.idle = time.AfterFunc(time.Minute, func() {
		l.gate <- struct{}{}
		defer func() { <-l.gate }()
		if l.generation == generation {
			r.discard(l)
		}
	})
}

func (r *Registry) with(ctx context.Context, b binding, owner api.Scope, discovery bool, run func(context.Context, *slot) error) (err error) {
	ctx, cancel := context.WithTimeout(telemetry.WithoutBaggage(ctx), b.server.Timeout)
	defer cancel()
	l := b.slots[owner]
	if l == nil {
		return api.ErrForbidden
	}
	select {
	case l.gate <- struct{}{}:
		defer func() { <-l.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.closed.Load() {
		return errors.New("MCP registry closed")
	}
	caller := tools.CurrentMCPCaller(ctx)
	var mount string
	if b.server.Mounted != nil {
		mount, err = b.server.Mounted(ctx, owner, caller, "")
		if err != nil || mount == "" {
			r.discard(l)
			if err == nil && !discovery {
				return api.ErrForbidden
			}
			return err
		}
	}
	// stdio workers have a hard 30-minute lifetime. Rotate before the limit.
	if l.peer != nil {
		pipe, _ := l.peer.t.(*stdio)
		if l.caller != caller || l.mount != mount || time.Since(l.created) >= 25*time.Minute || pipe != nil && pipe.dead.Load() {
			r.discard(l)
		}
	}
	if l.peer == nil {
		l.created = time.Now()
		l.peer, err = open(ctx, owner, b.server)
		if err != nil {
			return fmt.Errorf("open MCP server %s: %w", b.server.Name, err)
		}
		l.caller = caller
		l.mount = mount
	}
	ok := false
	defer func() {
		if !ok || r.closed.Load() {
			r.discard(l)
		} else {
			r.park(l)
		}
	}()
	err = run(ctx, l)
	ok = err == nil && ctx.Err() == nil
	return err
}

// discover limits both goroutines per caller and simultaneous remote
// discoveries per registry. Only complete, authorized catalogs are returned.
func (r *Registry) discover(ctx context.Context, owner api.Scope, selected []binding) ([]providers.ToolDefinition, error) {
	results := make([][]providers.ToolDefinition, len(selected))
	g, active := errgroup.WithContext(ctx)
	g.SetLimit(cap(r.discovery))
	for i, b := range selected {
		if active.Err() != nil {
			break
		}
		g.Go(func() error {
			select {
			case r.discovery <- struct{}{}:
				defer func() { <-r.discovery }()
			case <-active.Done():
				return active.Err()
			}
			return r.with(active, b, owner, true, func(ctx context.Context, l *slot) error {
				defs, err := l.catalog(ctx, b.grants[owner])
				if err != nil {
					return err
				}
				if b.server.Mounted != nil {
					current, err := b.server.Mounted(ctx, owner, l.caller, "")
					if err != nil {
						return err
					}
					if current == "" || l.mount != current {
						return api.ErrForbidden
					}
				}
				// Callers may project or rewrite schemas in-place.
				copyDefs := slices.Clone(defs)
				for j := range copyDefs {
					copyDefs[j].Parameters = slices.Clone(copyDefs[j].Parameters)
				}
				results[i] = copyDefs
				return nil
			})
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return slices.Concat(results...), ctx.Err()
}

// Revoke drops the local idle transport. The store is authoritative even
// when a different replica performs revocation or the slot is busy.
func (r *Registry) Revoke(owner api.Scope, server string) {
	for _, b := range r.servers {
		l := b.slots[owner]
		if l == nil || b.server.Name != server || b.server.Mounted == nil {
			continue
		}
		select {
		case l.gate <- struct{}{}:
			r.discard(l)
			<-l.gate
		default:
		}
	}
}

// Close is called after the owning harness drains. A registry is never reused
// across deployment revisions or credentials.
func (r *Registry) Close() {
	if r.closed.Swap(true) {
		return
	}
	var g errgroup.Group
	g.SetLimit(8)
	for _, b := range r.servers {
		for _, l := range b.slots {
			g.Go(func() error {
				l.gate <- struct{}{}
				defer func() { <-l.gate }()
				r.discard(l)
				return nil
			})
		}
	}
	_ = g.Wait()
}
