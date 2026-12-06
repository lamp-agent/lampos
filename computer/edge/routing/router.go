package routing

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type endpoint struct {
	mount   string
	channel Channel
}

type Channel interface {
	Call(context.Context, edge.Request) (edge.Response, error)
	Done() <-chan struct{}
	Close() error
}
type Forward func(context.Context, Route, edge.Request) (edge.Response, error)
type Authorize func(context.Context, Route, edge.Request) error
type CheckDevice func(context.Context, api.Scope, string, Route) error
type Router struct {
	plugins    *plugin.Registry
	tunnelID   string
	tunnel     TunnelPlugin
	id         string
	dir        Directory
	forward    Forward
	authorize  Authorize
	check      CheckDevice
	grace      time.Duration
	slots      chan struct{}
	localSlots chan struct{}
	mu         sync.Mutex
	closed     bool
	local      map[string]endpoint
}

func New(id string, dir Directory, grace time.Duration, check CheckDevice, auth Authorize, forward Forward) (*Router, error) {
	return NewWithTunnel(context.Background(), id, dir, grace, check, auth, forward, edgeTunnel{plugin.Base{Name: "sandbox.edge_tunnel", Slot: plugin.SlotSandboxDriver}}, nil)
}

// NewWithTunnel installs a compiled adapter only at the authorized local
// I/O boundary. The router retains both generation checks and authorization.
func NewWithTunnel(ctx context.Context, id string, dir Directory, grace time.Duration, check CheckDevice, auth Authorize, forward Forward, tunnel TunnelPlugin, cfg []byte) (*Router, error) {
	if (id != "" && !edge.ValidBindingID(id)) || dir == nil || auth == nil || check == nil || grace < 0 || grace > time.Minute {
		return nil, api.ErrInvalid
	}
	r := plugin.NewRegistry()
	if err := r.Register(tunnel, cfg, plugin.WithTimeout(5*time.Minute)); err != nil {
		return nil, err
	}
	if len(r.Plugins(plugin.SlotSandboxDriver)) != 1 {
		return nil, api.ErrInvalid
	}
	if err := r.Start(ctx); err != nil {
		return nil, err
	}
	return &Router{plugins: r, tunnelID: r.Describe()[0].ID, tunnel: tunnel, id: id, dir: dir, forward: forward, check: check, authorize: auth, grace: grace, slots: make(chan struct{}, 256), localSlots: make(chan struct{}, 256), local: make(map[string]endpoint)}, nil
}

// TunnelPlugin is the paired-device variant of the sandbox slot. A tunnel
// has no hypervisor operations, node key or direct filesystem access.
type TunnelPlugin interface {
	plugin.Plugin
	Exchange(context.Context, func() (edge.Response, error)) (edge.Response, error)
}

type edgeTunnel struct{ plugin.Base }

func (edgeTunnel) Exchange(_ context.Context, send func() (edge.Response, error)) (edge.Response, error) {
	return send()
}

func (r *Router) PluginDescriptors(ctx context.Context) []plugin.Descriptor {
	return r.plugins.List(ctx)
}
func (r *Router) ID() string { return r.id }
func validRoute(v Route) bool {
	return edge.ValidBindingID(v.Gateway) && edge.ValidBindingID(v.Generation)
}

type Lease struct {
	r       *Router
	owner   api.Scope
	device  string
	at      Route
	key     string
	channel Channel
}

func (r *Router) Attach(ctx context.Context, owner api.Scope, device, mount, generation string, ch Channel) (*Lease, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return nil, err
	}
	at := Route{r.id, generation}
	if owner.Validate() != nil || !edge.ValidBindingID(device) || !edge.ValidBindingID(mount) || !validRoute(at) || ch == nil {
		return nil, api.ErrInvalid
	}
	l := &Lease{r: r, owner: owner, device: device, at: at, key: routeKey(owner, device) + "/" + generation, channel: ch}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrDisconnected
	}
	if _, exists := r.local[l.key]; exists {
		r.mu.Unlock()
		return nil, api.ErrConflict
	}
	r.local[l.key] = endpoint{mount, ch}
	r.mu.Unlock()
	// Publish only a locally registered, current SQL generation. A delayed
	// attach cannot overwrite a newer attachment between lookup and replace.
	var err error
	for range 3 {
		var old Route
		old, err = r.dir.Lookup(ctx, owner, device)
		if err != nil {
			break
		}
		if err = r.check(ctx, owner, device, at); err != nil {
			break
		}
		var won bool
		won, err = r.dir.Replace(ctx, owner, device, old, at)
		if err != nil || won {
			break
		}
		// A previous generation can disconnect between lookup and publication.
		// Revalidate SQL ownership before replacing the newly observed route.
		err = ErrDisconnected
	}
	if err != nil {
		r.mu.Lock()
		delete(r.local, l.key)
		r.mu.Unlock()
		return nil, err
	}
	return l, nil
}
func (l *Lease) Refresh(ctx context.Context) error {
	if err := traffic.RequireLive(ctx, l.owner.TenantID, l.owner.UserID); err != nil {
		return err
	}
	if err := l.r.check(ctx, l.owner, l.device, l.at); err != nil {
		return err
	}
	ok, err := l.r.dir.Refresh(ctx, l.owner, l.device, l.at)
	if err == nil && !ok {
		return ErrDisconnected
	}
	return err
}
func (l *Lease) Disconnect(ctx context.Context) error {
	if err := traffic.RequireLive(ctx, l.owner.TenantID, l.owner.UserID); err != nil {
		return err
	}
	l.r.mu.Lock()
	delete(l.r.local, l.key)
	l.r.mu.Unlock()
	_ = l.channel.Close()
	return l.r.dir.Remove(ctx, l.owner, l.device, l.at)
}
func (r *Router) Local(ctx context.Context, at Route, q edge.Request) (edge.Response, error) {
	if err := traffic.RequireLive(ctx, q.Owner.TenantID, q.Owner.UserID); err != nil {
		return edge.Response{}, err
	}
	var z edge.Response
	if q.Validate() != nil || q.Passport == "" || len(q.Passport) > 64<<10 {
		return z, api.ErrForbidden
	}
	if !validRoute(at) || at.Gateway != r.id {
		return z, ErrDisconnected
	}
	select {
	case r.localSlots <- struct{}{}:
		defer func() { <-r.localSlots }()
	default:
		return z, api.ErrConflict
	}
	current, err := r.dir.Lookup(ctx, q.Owner, q.DeviceID)
	if err != nil {
		return z, err
	}
	if current != at {
		return z, ErrDisconnected
	}
	if err = r.authorize(ctx, at, q); err != nil {
		return z, err
	}
	r.mu.Lock()
	ep, ok := r.local[routeKey(q.Owner, q.DeviceID)+"/"+at.Generation]
	r.mu.Unlock()
	if !ok {
		return z, ErrDisconnected
	}
	if q.MountID != ep.mount {
		return z, api.ErrForbidden
	}
	ch := ep.channel
	select {
	case <-ch.Done():
		return z, ErrDisconnected
	default:
	}
	v, err := plugin.Invoke(ctx, r.plugins, r.tunnelID, "exchange", func(ctx context.Context) (edge.Response, error) {
		// The extension can only submit the exact authorized request once.
		send := sync.OnceValues(func() (edge.Response, error) {
			if err := ctx.Err(); err != nil {
				return edge.Response{}, err
			}
			if q.Operation == edge.Exec {
				return r.callExec(ctx, ch, at, q)
			}
			return ch.Call(ctx, q)
		})
		return r.tunnel.Exchange(ctx, send)
	})
	if err != nil {
		if ctx.Err() != nil {
			return z, ctx.Err()
		}
		if errors.Is(err, transport.ErrDisconnected) {
			return z, ErrDisconnected
		}
		return z, err
	}
	// A close, revocation or rebind can race a read already in progress. Keep
	// bytes from the previous generation out of the caller's model context.
	current, err = r.dir.Lookup(ctx, q.Owner, q.DeviceID)
	if err != nil {
		return z, err
	}
	if current != at {
		return z, ErrDisconnected
	}
	if err = r.authorize(ctx, at, q); err != nil {
		return z, err
	}
	return v, nil
}

// A device runs the command only while this stream remains open. Recheck the
// lease, session binding and approved invocation during long-running commands.
func (r *Router) callExec(ctx context.Context, ch Channel, at Route, q edge.Request) (edge.Response, error) {
	live, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-live.Done():
				return
			case <-ch.Done():
				cancel(ErrDisconnected)
				return
			case <-tick.C:
				check, stop := context.WithTimeout(live, time.Second)
				err := r.authorize(check, at, q)
				stop()
				if err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	defer func() { cancel(nil); <-done }()
	v, err := ch.Call(live, q)
	if cause := context.Cause(live); cause != nil {
		return edge.Response{}, cause
	}
	return v, err
}

func (r *Router) Dispatch(ctx context.Context, owner api.Scope, q edge.Request) (edge.Response, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return edge.Response{}, err
	}
	var z edge.Response
	if q.Validate() != nil || owner != q.Owner || q.Passport == "" || len(q.Passport) > 64<<10 {
		return z, api.ErrForbidden
	}
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	default:
		return z, api.ErrConflict
	}
	var until time.Time
	delay := 25 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return z, err
		}
		at, err := r.dir.Lookup(ctx, owner, q.DeviceID)
		if err != nil {
			return z, err
		}
		if validRoute(at) {
			var v edge.Response
			if at.Gateway == r.id {
				v, err = r.Local(ctx, at, q)
			} else if r.forward != nil {
				if err = r.authorize(ctx, at, q); err == nil {
					v, err = r.forward(ctx, at, q)
				}
			} else {
				err = ErrDisconnected
			}
			// Losing a reply after dispatch leaves the effect on the paired
			// device uncertain. Only a read may be sent a second time.
			if !errors.Is(err, ErrDisconnected) || (q.Operation != edge.Read && q.Operation != edge.List) {
				return v, err
			}
		}
		if until.IsZero() {
			until = time.Now().Add(r.grace)
		}
		left := time.Until(until)
		if left <= 0 {
			return z, ErrDisconnected
		}
		timer := time.NewTimer(min(delay, left))
		select {
		case <-ctx.Done():
			timer.Stop()
			return z, ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, 300*time.Millisecond)
	}
}

// Close releases local transports when a gateway drains. Disconnection callbacks
// remove only the directory generation they registered.
func (r *Router) Close() {
	r.mu.Lock()
	r.closed = true
	channels := make([]Channel, 0, len(r.local))
	for _, ep := range r.local {
		channels = append(channels, ep.channel)
	}
	r.mu.Unlock()
	for _, ch := range channels {
		_ = ch.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = r.plugins.Close(ctx)
}
