package hands

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd"
)

// A dropped Docker client can leave its helper running. Check the same daemon
// and owner label before allowing the carrier's processes to resume.
func (d *Docker) stopSnapshotHelper(ctx context.Context, r Resource) error {
	key := digest(r.Host, r.ID, r.OwnerKey)
	find := func() (string, error) {
		return d.ctl(ctx, "ps", "-aq", "--no-trunc", "--filter", "label=ai.lamp.hands.snapshot="+key)
	}
	ids, err := find()
	if err != nil {
		return err
	}
	for _, id := range strings.Fields(ids) {
		if _, err = d.ctl(ctx, "rm", "-f", id); err != nil {
			left, e := find()
			if e != nil || left != "" {
				return ErrUnavailable
			}
		}
	}
	return nil
}

func (d *Docker) WorkspaceSnapshot(ctx context.Context, r Resource, q wire.SnapshotRequest) (out wire.SnapshotResult, err error) {
	if q.Validate() != nil || r.Lane != wire.PersonalLane {
		return out, api.ErrInvalid
	}
	vol, err := d.checkedWorkspaceVolume(ctx, r)
	if err != nil {
		return out, err
	}
	info, ok, err := d.inspect(ctx, r)
	if err != nil {
		return out, err
	}
	if !ok || !info.State.Running || info.State.Paused {
		return out, ErrUnavailable
	}
	if _, err = d.ctl(ctx, "pause", info.ID); err != nil {
		return out, err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if e := d.stopSnapshotHelper(c, r); e != nil {
			err = errors.Join(err, e)
			return
		}
		_, e := d.ctl(c, "unpause", info.ID)
		err = errors.Join(err, e)
	}()
	body, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	// Freezing the carrier also suspends processes detached from an earlier job.
	result, err := d.command(ctx, body, wire.MaxSnapshotReply, "run", "--rm", "-i", "--label", "ai.lamp.hands.snapshot="+digest(r.Host, r.ID, r.OwnerKey), "--read-only", "--network", "none", "--pids-limit", "48", "--memory", "512m", "--cpus", "1", "--user", "0:0", "--cap-drop", "ALL", "--cap-add", "CHOWN", "--cap-add", "FOWNER", "--cap-add", "DAC_OVERRIDE", "--security-opt", "no-new-privileges=true", "--mount", "type=volume,src="+vol+",dst="+Workspace, "--entrypoint", "timeout", d.cfg.DesktopImage, "--kill-after=2s", "90s", "/usr/local/bin/lamp-guestd", "--snapshot-stdio")
	if err != nil {
		return out, err
	}
	if cause := guestd.SnapshotVolumeError(result.ExitCode); cause != nil {
		return out, cause
	}
	if result.ExitCode != 0 || result.Truncated || json.Unmarshal([]byte(result.Stdout), &out) != nil {
		return out, ErrUnavailable
	}
	return out, nil
}

func (m *Mock) WorkspaceSnapshot(ctx context.Context, r Resource, q wire.SnapshotRequest) (out wire.SnapshotResult, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q.Validate() != nil || r.Lane != wire.PersonalLane || m.items[r.ID].ref != r {
		return out, api.ErrForbidden
	}
	if m.snapshotRoot == "" {
		m.snapshotRoot, err = os.MkdirTemp("", "lamp-mock-snapshot-")
		if err != nil {
			return out, err
		}
	}
	root := filepath.Join(m.snapshotRoot, digest(r.ID, r.OwnerKey))
	state, sessions := filepath.Join(root, "state"), filepath.Join(root, "sessions")
	if err = os.MkdirAll(state, 0700); err != nil {
		return out, err
	}
	work := sessions
	if q.Action != "abandon" {
		work = filepath.Join(sessions, q.SessionID)
	}
	if err = os.MkdirAll(work, 0700); err != nil {
		return out, err
	}
	dir, err := os.Open(sessions)
	if err != nil {
		return out, err
	}
	defer dir.Close()
	return guestd.ApplyWorkspaceSnapshot(ctx, state, dir, q, false)
}

func (m *Mock) closeSnapshots() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snapshotRoot != "" {
		_ = os.RemoveAll(m.snapshotRoot)
		m.snapshotRoot = ""
	}
}
