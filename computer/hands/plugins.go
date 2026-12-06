package hands

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type DriverInventory interface {
	PluginDescriptors(context.Context) []plugin.Descriptor
}

// LocalDriverPlugin is the standalone Hands variant. The node host uses
// drivers.SandboxDriverPlugin because it also schedules and snapshots guests.
type LocalDriverPlugin interface {
	plugin.Plugin
	Driver
}

type localAdapter struct {
	plugin.Base
	Driver
}

type localDriver struct {
	backend  LocalDriverPlugin
	registry *plugin.Registry
	id       string
}

func newLocalDriver(ctx context.Context, d Driver, cfg json.RawMessage) (*localDriver, error) {
	p, ok := d.(LocalDriverPlugin)
	if !ok {
		name := "sandbox.local"
		switch d.(type) {
		case *Docker:
			name = "sandbox.docker"
		case *Mock:
			name = "sandbox.mock"
		}
		p = &localAdapter{plugin.Base{Name: name, Slot: plugin.SlotSandboxDriver}, d}
	}
	r := plugin.NewRegistry()
	if err := r.Register(p, cfg, plugin.WithTimeout(15*time.Minute)); err != nil {
		return nil, err
	}
	if len(r.Plugins(plugin.SlotSandboxDriver)) != 1 {
		return nil, api.ErrInvalid
	}
	if err := r.Start(ctx); err != nil {
		return nil, err
	}
	return &localDriver{p, r, r.Describe()[0].ID}, nil
}

func (d *localDriver) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.registry.Close(ctx)
}

func (d *localDriver) call(ctx context.Context, hook string, fn func(context.Context) error) error {
	return d.registry.CallSync(ctx, d.id, hook, fn)
}

func (d *localDriver) Recover(ctx context.Context, host string) error {
	return d.call(ctx, "recover", func(ctx context.Context) error { return d.backend.Recover(ctx, host) })
}
func (d *localDriver) Warm(ctx context.Context, r Resource) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	return d.call(ctx, "warm", func(ctx context.Context) error { return d.backend.Warm(ctx, r) })
}
func (d *localDriver) Remove(ctx context.Context, r Resource) error {
	return d.call(ctx, "remove", func(ctx context.Context) error { return d.backend.Remove(ctx, r) })
}
func (d *localDriver) RunBundle(ctx context.Context, r Resource, q wire.RunRequest, b BundleSource) (wire.Result, error) {
	return localResult(ctx, d, "run_bundle", func(ctx context.Context) (wire.Result, error) { return d.backend.RunBundle(ctx, r, q, b) })
}
func (d *localDriver) EnsureDesktop(ctx context.Context, r Resource) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	return d.call(ctx, "ensure_desktop", func(ctx context.Context) error { return d.backend.EnsureDesktop(ctx, r) })
}
func (d *localDriver) State(ctx context.Context, r Resource) (string, error) {
	return localResult(ctx, d, "state", func(ctx context.Context) (string, error) { return d.backend.State(ctx, r) })
}
func (d *localDriver) Transition(ctx context.Context, r Resource, action string) error {
	return d.call(ctx, "transition", func(ctx context.Context) error { return d.backend.Transition(ctx, r, action) })
}
func (d *localDriver) Operate(ctx context.Context, r Resource, q wire.DesktopRequest) (wire.DesktopResult, error) {
	return localResult(ctx, d, "operate", func(ctx context.Context) (wire.DesktopResult, error) { return d.backend.Operate(ctx, r, q) })
}
func (d *localDriver) Stream(ctx context.Context, r Resource, control bool) (io.ReadWriteCloser, error) {
	return d.stream(ctx, "stream", func(ctx context.Context) (io.ReadWriteCloser, error) { return d.backend.Stream(ctx, r, control) })
}
func (d *localDriver) stream(ctx context.Context, hook string, fn func(context.Context) (io.ReadWriteCloser, error)) (io.ReadWriteCloser, error) {
	var v io.ReadWriteCloser
	err := d.registry.Open(ctx, d.id, hook, func(ctx context.Context) error {
		var err error
		v, err = fn(ctx)
		if err == nil && v == nil {
			return ErrUnavailable
		}
		return err
	})
	if err != nil && v != nil {
		_ = v.Close()
		return nil, err
	}
	return v, err
}
func localResult[T any](ctx context.Context, d *localDriver, hook string, fn func(context.Context) (T, error)) (T, error) {
	var v T
	err := d.call(ctx, hook, func(ctx context.Context) error {
		var err error
		v, err = fn(ctx)
		return err
	})
	return v, err
}

func (s *Service) PluginDescriptors(ctx context.Context) []plugin.Descriptor {
	if s.local != nil {
		return s.local.registry.List(ctx)
	}
	if s.cfg.DriverInventory != nil {
		return s.cfg.DriverInventory.PluginDescriptors(ctx)
	}
	return []plugin.Descriptor{}
}

func (s *Service) driverPlugins(w http.ResponseWriter, r *http.Request, id requestIdentity) {
	var q wire.PluginQuery
	if !decodeLimit(w, r, &q, 4096) || !id.checkSession(w, q.SessionID) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) || !id.allowDesktop(r.Context(), w, "status", false) {
		return
	}
	if !wire.ValidSessionID(q.SessionID) {
		respond(w, nil, api.ErrInvalid)
		return
	}
	respond(w, s.PluginDescriptors(r.Context()), nil)
}
