package dockerdev

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

func (d *Driver) lock(s drivers.Spec) func() {
	id := s.InstanceID()
	i := int(id[0])*31 + int(id[1])
	l := &d.locks[i%len(d.locks)]
	l.Lock()
	return l.Unlock
}

func (d *Driver) action(ctx context.Context, id, action string) error {
	return d.json(ctx, "POST", "/containers/"+id+"/"+action, nil, nil)
}

func (d *Driver) Boot(ctx context.Context, s drivers.Spec, restore io.Reader) (result error) {
	if err := s.Validate(); err != nil {
		return err
	}
	defer d.lock(s)()
	if err := d.capability(ctx, s); err != nil {
		return err
	}
	guest, err := d.inspect(ctx, s, "guest")
	if err == nil {
		if err = d.checkContainer(s, "guest", guest); err != nil {
			return err
		}
		relay, err := d.checked(ctx, s, "relay")
		if err != nil {
			return err
		}
		if !relay.State.Running {
			return errors.New("workspace relay stopped; recover from the last cold snapshot")
		}
		if relay.State.Paused {
			if err = d.action(ctx, relay.ID, "unpause"); err != nil {
				return err
			}
		}
		if s.Security.EgressMode == security.EgressFiltered {
			egress, err := d.checked(ctx, s, "egress")
			if err != nil {
				return err
			}
			if !egress.State.Running {
				return errors.New("Docker egress guard stopped; recover with a new generation")
			}
			if egress.State.Paused {
				if err = d.action(ctx, egress.ID, "unpause"); err != nil {
					return err
				}
			}
			if err := d.guardReady(ctx, s); err != nil {
				return err
			}
		}
		for _, role := range []string{"ctl", "data"} {
			if _, err = d.volumes(ctx, s, role, false); err != nil {
				return err
			}
		}
		if guest.State.Paused {
			err = d.action(ctx, guest.ID, "unpause")
		} else if !guest.State.Running {
			err = d.action(ctx, guest.ID, "start")
		}
		if err != nil {
			return err
		}
		return d.ready(ctx, s)
	}
	if !errors.Is(err, errMissing) {
		return err
	}
	// A guest container is the publication marker, created only after the
	// restore archive is fully accepted. Reclaim interrupted staging first.
	if err = d.remove(ctx, s); err != nil {
		return err
	}
	// At this point no published instance exists. If staging or readiness
	// fails, release this attempt's guard, relay, guest and named volumes
	// before unlocking the instance. Existing hot guests use the path above.
	defer func() {
		if result != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			result = errors.Join(result, d.remove(cleanup, s))
		}
	}()
	for _, role := range []string{"data", "ctl"} {
		if _, err = d.volumes(ctx, s, role, true); err != nil {
			return err
		}
	}
	relay, err := d.createContainer(ctx, s, "relay")
	if err != nil {
		return err
	}
	if err = d.action(ctx, relay.ID, "start"); err != nil {
		return err
	}
	if err = d.importTar(ctx, relay.ID, restore, int64(s.Security.DiskQuotaMB)<<20, s.DiskID(), d.policy(s)); err != nil {
		return err
	}
	if s.Security.EgressMode == security.EgressFiltered {
		guard, err := d.createContainer(ctx, s, "egress")
		if err != nil {
			return err
		}
		if err = d.action(ctx, guard.ID, "start"); err != nil {
			return err
		}
		if err = d.guardReady(ctx, s); err != nil {
			return err
		}
	}
	guest, err = d.createContainer(ctx, s, "guest")
	if err != nil {
		return err
	}
	if err = d.action(ctx, guest.ID, "start"); err != nil {
		return err
	}
	return d.ready(ctx, s)
}

// The egress helper publishes this fixed socket only after installing the
// administrator's allowlist and the public TLS certificate. Check the helper
// independently of guest readiness, including when reconnecting an instance.
func (d *Driver) guardReady(ctx context.Context, s drivers.Spec) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		guard, err := d.checked(ctx, s, "egress")
		if err != nil {
			return err
		}
		if !guard.State.Running || guard.State.Paused {
			return errors.New("Docker egress guard is unavailable")
		}
		r, err := d.request(ctx, "HEAD", "/containers/"+guard.ID+"/archive?path=%2Frun%2Flamp%2Fegress.sock", nil, "")
		if err == nil {
			return r.Close()
		}
		if !errors.Is(err, errMissing) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Docker egress guard readiness: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

func (d *Driver) ready(ctx context.Context, s drivers.Spec) error {
	token, err := drivers.GuestToken(d.cfg.GuestKey, s)
	if err != nil {
		return err
	}
	c, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, s) })
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if err = c.Health(ctx); err == nil {
			return nil
		}
		v, e := d.inspect(ctx, s, "guest")
		if e == nil && !v.State.Running {
			return errors.New("Docker guest exited before authenticated readiness")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Docker guest readiness: %w", errors.Join(ctx.Err(), err))
		case <-tick.C:
		}
	}
}

func (d *Driver) checked(ctx context.Context, s drivers.Spec, role string) (inspected, error) {
	v, err := d.inspect(ctx, s, role)
	if err != nil {
		return v, err
	}
	return v, d.checkContainer(s, role, v)
}

func (d *Driver) Pause(ctx context.Context, s drivers.Spec) error {
	if err := s.Validate(); err != nil {
		return err
	}
	defer d.lock(s)()
	return d.setPaused(ctx, s, true)
}

func (d *Driver) Resume(ctx context.Context, s drivers.Spec) error {
	if err := s.Validate(); err != nil {
		return err
	}
	defer d.lock(s)()
	return d.setPaused(ctx, s, false)
}

func (d *Driver) setPaused(ctx context.Context, s drivers.Spec, paused bool) error {
	roles, action := []string{"guest", "relay"}, "pause"
	if s.Security.EgressMode == security.EgressFiltered {
		roles = append(roles, "egress")
	}
	if !paused {
		roles, action = []string{"relay", "guest"}, "unpause"
	}
	if !paused && s.Security.EgressMode == security.EgressFiltered {
		roles = []string{"relay", "egress", "guest"}
	}
	for _, role := range roles {
		v, err := d.checked(ctx, s, role)
		if err != nil {
			return err
		}
		if !v.State.Running {
			return fmt.Errorf("Docker %s stopped", role)
		}
		if v.State.Paused != paused {
			if err = d.action(ctx, v.ID, action); err != nil {
				return err
			}
		}
		if role == "egress" && !paused {
			if err := d.guardReady(ctx, s); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *Driver) DialGuest(ctx context.Context, s drivers.Spec) (net.Conn, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	v, err := d.checked(ctx, s, "guest")
	if err != nil {
		return nil, err
	}
	if !v.State.Running || v.State.Paused {
		return nil, errors.New("Docker guest unavailable")
	}
	r, err := d.checked(ctx, s, "relay")
	if err != nil {
		return nil, err
	}
	p := r.NetworkSettings.Ports[guestPort]
	if !r.State.Running || r.State.Paused || len(p) != 1 || p[0].HostIP != "127.0.0.1" {
		return nil, api.ErrForbidden
	}
	n, err := strconv.Atoi(p[0].HostPort)
	if err != nil || n < 1 || n > 65535 {
		return nil, api.ErrInvalid
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", p[0].HostPort))
}

func (d *Driver) ExportWorkspace(ctx context.Context, s drivers.Spec, out io.Writer) error {
	if err := s.Validate(); err != nil {
		return err
	}
	defer d.lock(s)()
	v, err := d.checked(ctx, s, "guest")
	if err != nil {
		return err
	}
	if !v.State.Paused {
		return fmt.Errorf("%w: pause guest before snapshot", api.ErrConflict)
	}
	r, err := d.checked(ctx, s, "relay")
	if err != nil {
		return err
	}
	src, err := d.request(ctx, "GET", "/containers/"+r.ID+"/archive?path=%2Fhome%2Flamp%2F.", nil, "")
	if err != nil {
		return err
	}
	defer src.Close()
	return workspaceTar(ctx, out, src, int64(s.Security.DiskQuotaMB)<<20, true, s.DiskID(), d.policy(s))
}

func (d *Driver) Destroy(ctx context.Context, s drivers.Spec) error {
	if err := s.Validate(); err != nil {
		return err
	}
	defer d.lock(s)()
	return d.remove(ctx, s)
}

func (d *Driver) remove(ctx context.Context, s drivers.Spec) error {
	for _, role := range []string{"guest", "egress", "relay"} {
		v, err := d.inspect(ctx, s, role)
		if errors.Is(err, errMissing) {
			continue
		}
		if err != nil {
			return err
		}
		if err = d.json(ctx, "DELETE", "/containers/"+v.ID+"?force=1&v=1", nil, nil); err != nil && !errors.Is(err, errMissing) {
			return err
		}
	}
	for _, role := range []string{"data", "ctl"} {
		v, err := d.volumes(ctx, s, role, false)
		if errors.Is(err, errMissing) {
			continue
		}
		if err != nil {
			return err
		}
		if err = d.json(ctx, "DELETE", "/volumes/"+v.Name, nil, nil); err != nil && !errors.Is(err, errMissing) {
			return err
		}
	}
	return nil
}
