//go:build linux

package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
)

func (d *Driver) client(l location, m instance) (*guestd.Client, error) {
	token, err := drivers.GuestToken(d.cfg.GuestKey, m.Spec)
	if err != nil {
		return nil, err
	}
	return guestd.NewClient(m.Spec.InstanceID(), token, l.guest(m.UID))
}
func (d *Driver) ready(ctx context.Context, l location, m instance) (err error) {
	if err := d.ensureGuard(ctx, l, m); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, stopGuard(context.Background(), l, m))
		}
	}()
	c, err := d.client(l, m)
	if err != nil {
		return err
	}
	defer c.Close()
	check, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	return wait(check, func() error { return c.Health(check) })
}
func (d *Driver) Boot(ctx context.Context, s drivers.Spec, restore io.Reader) error {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return err
	}
	defer unlock()
	m, err := d.record(s)
	l := d.loc(s)
	if err == nil {
		switch m.Phase {
		case "hot":
			return d.ready(ctx, l, m)
		case "building": // Guest operations cannot be admitted in this phase.
		default:
			return api.ErrConflict
		}
		if err = d.discard(ctx, l, m); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.Security.EgressMode == security.EgressFiltered && len(d.cfg.AllowedOrigins) == 0 {
		return fmt.Errorf("%w: filtered Firecracker guest requires egress origins", api.ErrInvalid)
	}
	if err = os.MkdirAll(l.meta, 0700); err != nil {
		return err
	}
	uid, err := d.reserve(s)
	if err != nil {
		return err
	}
	m = instance{Spec: s, UID: uid, Phase: "building", EgressPolicy: egress.PolicyBinding(d.originDigest, s.Security)}
	if err = store(l, m); err != nil {
		d.release(m)
		return err
	}
	if err = d.prepare(ctx, l, m, restore); err == nil {
		err = d.launch(ctx, l, m)
	}
	if err == nil {
		err = d.ensureGuard(ctx, l, m)
	}
	if err == nil {
		err = l.monitor(uid).configure(ctx, s.Security)
	}
	if err == nil {
		err = d.ready(ctx, l, m)
	}
	if err == nil {
		m.Phase = "hot"
		err = store(l, m)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return errors.Join(err, d.discard(cleanup, l, m))
	}
	return nil
}

func (d *Driver) Pause(ctx context.Context, s drivers.Spec) error {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return err
	}
	defer unlock()
	m, err := d.record(s)
	if err != nil {
		return err
	}
	l := d.loc(s)
	if m.Phase == "warm" {
		return errors.Join(stopGuard(ctx, l, m), stop(ctx, l))
	}
	if m.Phase == "pausing" || m.Phase == "thawing" {
		if err = d.thaw(ctx, l, &m); err != nil {
			return err
		}
	}
	if m.Phase != "hot" {
		return api.ErrConflict
	}
	c, err := d.client(l, m)
	if err != nil {
		return err
	}
	defer c.Close()
	m.Phase = "pausing"
	if err = store(l, m); err != nil {
		return err
	}
	err = d.freeze(ctx, l, m, c)
	if err != nil {
		rescue, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return errors.Join(err, d.thaw(rescue, l, &m))
	}
	m.Phase = "warm"
	if err = store(l, m); err != nil {
		return err
	}
	return stop(ctx, l)
}

type limitedWriter struct {
	w io.Writer
	n int64
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.n {
		return 0, errors.New("guest archive exceeds quota")
	}
	n, err := w.w.Write(p)
	w.n -= int64(n)
	return n, err
}
func (d *Driver) freeze(ctx context.Context, l location, m instance, c *guestd.Client) error {
	if err := c.Quiesce(ctx); err != nil {
		return err
	}
	f, err := os.CreateTemp(l.meta, "archive-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = c.ExportFrozen(ctx, &limitedWriter{f, min(int64(m.Spec.Security.DiskQuotaMB)<<20, 5<<30) + (400 << 20)})
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	// Drop all guest connections before saving device state.
	c.Close()
	if err = stopGuard(ctx, l, m); err != nil {
		return err
	}
	mon := l.monitor(m.UID)
	if err = mon.transition(ctx, "Paused"); err != nil {
		return err
	}
	for _, v := range []string{"memory", "state"} {
		if err = os.Remove(filepath.Join(l.root, "snap", v)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err = mon.snapshot(ctx); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(l.meta, "portable.tar")); err != nil {
		return err
	}
	for _, v := range []string{"snap/memory", "snap/state", "workspace.ext4", "snap"} {
		if err = syncPath(filepath.Join(l.root, v)); err != nil {
			return err
		}
	}
	return syncPath(l.meta)
}
func (d *Driver) thaw(ctx context.Context, l location, m *instance) (err error) {
	if err := d.ensureGuard(ctx, l, *m); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, stopGuard(context.Background(), l, *m))
		}
	}()
	mon := l.monitor(m.UID)
	v, err := mon.state(ctx)
	if err != nil {
		return err
	}
	switch v {
	case "Paused":
		if err = mon.transition(ctx, "Resumed"); err != nil {
			return err
		}
	case "Running":
	default:
		return fmt.Errorf("cannot thaw Firecracker state %q", v)
	}
	c, err := d.client(l, *m)
	if err != nil {
		return err
	}
	defer c.Close()
	until, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if err = wait(until, func() error { return c.Thaw(until) }); err != nil {
		return err
	}
	m.Phase = "hot"
	return store(l, *m)
}
func (d *Driver) Resume(ctx context.Context, s drivers.Spec) error {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return err
	}
	defer unlock()
	m, err := d.record(s)
	if err != nil {
		return err
	}
	l := d.loc(s)
	switch m.Phase {
	case "hot":
		return d.ready(ctx, l, m)
	case "pausing", "thawing":
		return d.thaw(ctx, l, &m)
	case "warm":
	default:
		return api.ErrConflict
	}
	// Loading requires an unconfigured VMM. Retain the immutable snapshot
	// while retrying a partially completed load.
	if err = stop(ctx, l); err != nil {
		return err
	}
	if err = d.launch(ctx, l, m); err != nil {
		return err
	}
	err = l.monitor(m.UID).load(ctx)
	if err == nil {
		m.Phase = "thawing"
		err = store(l, m)
	}
	if err != nil {
		rescue, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return errors.Join(err, stop(rescue, l))
	}
	return d.thaw(ctx, l, &m)
}
func (d *Driver) ExportWorkspace(ctx context.Context, s drivers.Spec, dst io.Writer) error {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return err
	}
	defer unlock()
	m, err := d.record(s)
	if err != nil {
		return err
	}
	if m.Phase != "warm" || dst == nil {
		return api.ErrConflict
	}
	f, err := os.Open(filepath.Join(d.loc(s).meta, "portable.tar"))
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(dst, contextReader{ctx, f})
	return err
}
func (d *Driver) DialGuest(ctx context.Context, s drivers.Spec) (net.Conn, error) {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return nil, err
	}
	defer unlock()
	m, err := d.record(s)
	if err != nil {
		return nil, err
	}
	if m.Phase != "hot" {
		return nil, api.ErrConflict
	}
	l := d.loc(s)
	if err := d.ensureGuard(ctx, l, m); err != nil {
		return nil, err
	}
	return l.guest(m.UID)(ctx)
}
func (d *Driver) discard(ctx context.Context, l location, m instance) error {
	if err := errors.Join(stopGuard(ctx, l, m), stop(ctx, l)); err != nil {
		return err
	}
	if err := os.RemoveAll(l.jail); err != nil {
		return err
	}
	if err := d.release(m); err != nil {
		return err
	}
	return os.RemoveAll(l.meta)
}
func (d *Driver) Destroy(ctx context.Context, s drivers.Spec) error {
	unlock, err := d.lock(ctx, s)
	if err != nil {
		return err
	}
	defer unlock()
	m, err := d.record(s)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	l := d.loc(s)
	m.Phase = "deleting"
	if err = store(l, m); err != nil {
		return err
	}
	return d.discard(ctx, l, m)
}
