package hands

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func (d *Docker) PurgeSession(ctx context.Context, r Resource, session string) error {
	if r.Lane != wire.PersonalLane || !wire.ValidSessionID(session) {
		return api.ErrInvalid
	}
	live, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := d.workspaceHelper(live, r, "--purge-personal", session); err != nil {
		return err
	}
	d.closeSessionTab(live, r, session)
	return nil
}

func (d *Docker) ResetDesktop(ctx context.Context, r Resource) error {
	if r.Lane != wire.PersonalLane || r.OwnerKey == "" {
		return api.ErrForbidden
	}
	i, exists, err := d.inspect(ctx, r)
	if err != nil {
		return err
	}
	if exists {
		if _, err := d.ctl(ctx, "rm", "-f", i.ID); err != nil {
			return err
		}
	}
	volume := r.ID + "-workspace"
	result, err := d.command(ctx, nil, 64<<10, "volume", "inspect", "--format", "{{json .}}", volume)
	if err != nil {
		return err
	}
	if result.ExitCode == 0 {
		var v struct {
			Name, Driver    string
			Labels, Options map[string]string
		}
		if result.Truncated || json.Unmarshal([]byte(result.Stdout), &v) != nil || v.Name != volume || v.Driver != "local" || len(v.Options) != 0 || v.Labels[labelHost] != r.Host || v.Labels[labelOwner] != r.OwnerKey {
			return api.ErrForbidden
		}
		if _, err := d.ctl(ctx, "volume", "rm", volume); err != nil {
			return err
		}
	} else if !strings.Contains(strings.ToLower(result.Stderr), "no such volume") {
		return ErrUnavailable
	}
	return nil
}

func (m *Mock) PurgeSession(ctx context.Context, r Resource, session string) error {
	if r.Lane != wire.PersonalLane || !wire.ValidSessionID(session) {
		return api.ErrInvalid
	}
	state, err := m.State(ctx, r)
	if err != nil {
		return err
	}
	if state != Running {
		return ErrUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snapshotRoot != "" {
		return os.RemoveAll(filepath.Join(m.snapshotRoot, digest(r.ID, r.OwnerKey), "sessions", session))
	}
	return nil
}

func (m *Mock) ResetDesktop(ctx context.Context, r Resource) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Lane != wire.PersonalLane || r.OwnerKey == "" {
		return api.ErrForbidden
	}
	if v, ok := m.items[r.ID]; ok {
		if v.ref != r {
			return api.ErrForbidden
		}
		delete(m.items, r.ID)
	}
	// A prior attempt may have removed the carrier before deleting snapshots.
	if m.snapshotRoot != "" {
		return os.RemoveAll(filepath.Join(m.snapshotRoot, digest(r.ID, r.OwnerKey)))
	}
	return nil
}
