package drivers

import (
	"context"
	"fmt"
	"io"
	"net"
	"reflect"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

// Lane describes a node-owned desktop or worker backend. Node secrets stay
// outside registry configuration, descriptors and the extension manifest.
type Lane struct {
	Image  string
	derive func(Spec) (string, error)
}

// NodeLane binds the node's private token source. Open never gives the
// factory this function. Only a specific fenced Boot can provision a token.
func NodeLane(image string, derive func(Spec) (string, error)) Lane {
	return Lane{Image: image, derive: derive}
}

type provisionKey struct{}
type provisionGrant struct {
	spec  Spec
	token string
}

// ProvisionToken retrieves the guest credential for the exact instance
// admitted by the node. Use it synchronously from a compiled driver's Boot.
func ProvisionToken(ctx context.Context, s Spec) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	g, ok := ctx.Value(provisionKey{}).(provisionGrant)
	if !ok || g.spec != s || g.token == "" {
		return "", api.ErrForbidden
	}
	return g.token, nil
}

// SandboxDriverPlugin is the compiled node extension point. The node owns the
// operation journal and fence checks. An opened backend belongs to one lane,
// or to both lanes if they use the same driver and image.
type SandboxDriverPlugin interface {
	plugin.Plugin
	OpenDriver(context.Context, Lane) (HypervisorDriver, error)
}

// Factory adapts built-in constructors and stateless external factories.
type Factory struct {
	plugin.Base
	Open func(context.Context, Lane) (HypervisorDriver, error)
}

func (f Factory) OpenDriver(ctx context.Context, lane Lane) (HypervisorDriver, error) {
	return f.Open(ctx, lane)
}

// Open resolves only typed node drivers. In particular, a paired edge tunnel
// cannot be selected as a node hypervisor.
func Open(ctx context.Context, r *plugin.Registry, name string, lane Lane) (HypervisorDriver, error) {
	id := "sandbox." + name
	for _, desc := range r.Describe() {
		if desc.Kind != plugin.SlotSandboxDriver || desc.ID != id {
			continue
		}
		p, _ := r.Lookup(id)
		factory, ok := p.(SandboxDriverPlugin)
		if !ok {
			return nil, api.ErrInvalid
		}
		d := &managedDriver{registry: r, id: id, derive: lane.derive}
		err := d.call(ctx, "open", func(ctx context.Context) error {
			var err error
			d.backend, err = factory.OpenDriver(ctx, Lane{Image: lane.Image})
			if d.backend == nil || reflect.ValueOf(d.backend).Kind() == reflect.Pointer && reflect.ValueOf(d.backend).IsNil() {
				d.backend = nil
				if err != nil {
					return err
				}
				return fmt.Errorf("%w: empty sandbox backend", api.ErrInvalid)
			}
			return err
		})
		if err != nil {
			if d.backend != nil {
				_ = d.Close()
			}
			return nil, err
		}
		if probe, ok := d.backend.(hostCapacity); ok {
			return &capacityDriver{d, probe}, nil
		}
		return d, nil
	}
	return nil, fmt.Errorf("%w: unrecognized node driver", api.ErrInvalid)
}

type managedDriver struct {
	registry  *plugin.Registry
	id        string
	backend   HypervisorDriver
	derive    func(Spec) (string, error)
	closeOnce sync.Once
	closeErr  error
}

// The per-instance fence and archive stream must stay owned until a host
// operation actually returns. Native drivers cooperate with context deadlines.
func (d *managedDriver) call(ctx context.Context, hook string, fn func(context.Context) error) error {
	return d.registry.CallSync(ctx, d.id, hook, fn)
}

func (d *managedDriver) Boot(ctx context.Context, s Spec, src io.Reader) error {
	return d.call(ctx, "boot", func(ctx context.Context) error {
		if d.derive != nil {
			token, err := d.derive(s)
			if err != nil {
				return err
			}
			ctx = context.WithValue(ctx, provisionKey{}, provisionGrant{s, token})
		}
		return d.backend.Boot(ctx, s, src)
	})
}

func (d *managedDriver) Pause(ctx context.Context, s Spec) error {
	return d.call(ctx, "pause", func(ctx context.Context) error { return d.backend.Pause(ctx, s) })
}

func (d *managedDriver) Resume(ctx context.Context, s Spec) error {
	return d.call(ctx, "resume", func(ctx context.Context) error { return d.backend.Resume(ctx, s) })
}

func (d *managedDriver) ExportWorkspace(ctx context.Context, s Spec, dst io.Writer) error {
	return d.call(ctx, "export_workspace", func(ctx context.Context) error { return d.backend.ExportWorkspace(ctx, s, dst) })
}

func (d *managedDriver) Destroy(ctx context.Context, s Spec) error {
	return d.call(ctx, "destroy", func(ctx context.Context) error { return d.backend.Destroy(ctx, s) })
}

func (d *managedDriver) DialGuest(ctx context.Context, s Spec) (conn net.Conn, err error) {
	err = d.call(ctx, "dial_guest", func(ctx context.Context) error {
		var dialErr error
		conn, dialErr = d.backend.DialGuest(ctx, s)
		if dialErr == nil && conn == nil {
			return net.ErrClosed
		}
		return dialErr
	})
	if err != nil && conn != nil {
		_ = conn.Close()
		conn = nil
	}
	return conn, err
}

func (d *managedDriver) Close() error {
	d.closeOnce.Do(func() {
		if c, ok := d.backend.(io.Closer); ok {
			d.closeErr = d.call(context.Background(), "close_driver", func(context.Context) error { return c.Close() })
		}
	})
	return d.closeErr
}

// Preserve Docker VM capacity probes without claiming this capability on
// hypervisors whose capacity is measured directly from the host.
type hostCapacity interface {
	HostLimits(context.Context) (int64, int64, error)
}

type capacityDriver struct {
	*managedDriver
	probe hostCapacity
}

func (d *capacityDriver) HostLimits(ctx context.Context) (cpu, memory int64, err error) {
	err = d.call(ctx, "host_limits", func(ctx context.Context) error {
		var probeErr error
		cpu, memory, probeErr = d.probe.HostLimits(ctx)
		return probeErr
	})
	return cpu, memory, err
}
