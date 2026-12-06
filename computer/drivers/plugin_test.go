package drivers_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

type externalBackend struct {
	drivers.HypervisorDriver
	closed int
}

func (*externalBackend) Boot(ctx context.Context, s drivers.Spec, _ io.Reader) error {
	token, err := drivers.ProvisionToken(ctx, s)
	if err != nil || token != "instance-bound" {
		return errors.New("missing provisioning token")
	}
	s.Fence++
	if _, err = drivers.ProvisionToken(ctx, s); !errors.Is(err, api.ErrForbidden) {
		return errors.New("accepted a different fence")
	}
	return nil
}

func (d *externalBackend) Close() error                              { d.closed++; return nil }
func (d *externalBackend) Pause(context.Context, drivers.Spec) error { panic("boom") }
func (d *externalBackend) Resume(ctx context.Context, _ drivers.Spec) error {
	<-ctx.Done()
	return ctx.Err()
}
func (d *externalBackend) HostLimits(context.Context) (int64, int64, error) { return 4, 1024, nil }

func TestExternalNodeDriverIsTypedAndFailClosed(t *testing.T) {
	r := plugin.NewRegistry()
	backend := &externalBackend{}
	makeDriver := func(_ context.Context, lane drivers.Lane) (drivers.HypervisorDriver, error) {
		if lane.Image != "custom" {
			return nil, api.ErrForbidden
		}
		return backend, nil
	}
	p := drivers.Factory{Base: plugin.Base{Name: "sandbox.external", Slot: plugin.SlotSandboxDriver}, Open: makeDriver}
	if err := r.Register(p, nil, plugin.WithFailurePolicy(plugin.FailOpen)); !errors.Is(err, plugin.ErrInvalid) {
		t.Fatal(err)
	}
	if err := r.Register(p, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Register(plugin.Base{Name: "sandbox.edge_tunnel", Slot: plugin.SlotSandboxDriver}, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if _, err := drivers.Open(t.Context(), r, "edge_tunnel", drivers.Lane{}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("edge tunnel accepted as a host", err)
	}
	if _, err := drivers.Open(t.Context(), r, "external", drivers.Lane{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	d, err := drivers.Open(t.Context(), r, "external", drivers.NodeLane("custom", func(drivers.Spec) (string, error) { return "instance-bound", nil }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = drivers.ProvisionToken(t.Context(), drivers.Spec{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("ambient provisioning token", err)
	}
	if err = d.Boot(t.Context(), drivers.Spec{Fence: 1}, nil); err != nil {
		t.Fatal(err)
	}
	if err = d.Pause(t.Context(), drivers.Spec{}); !errors.Is(err, plugin.ErrPanic) {
		t.Fatal("panic escaped", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err = d.Resume(ctx, drivers.Spec{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	cpu, mem, err := d.(interface {
		HostLimits(context.Context) (int64, int64, error)
	}).HostLimits(t.Context())
	if err != nil || cpu != 4 || mem != 1024 {
		t.Fatal(cpu, mem, err)
	}
	for range 2 {
		if err = d.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
	}
	if backend.closed != 1 {
		t.Fatal("driver closed more than once")
	}
}
