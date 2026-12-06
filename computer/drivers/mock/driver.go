// Package mock runs the real guest file service in process, with private local
// fixture directories standing in for VM disks. Guest command execution is off.
package mock

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/snapshot"
)

var _ drivers.HypervisorDriver = (*Driver)(nil)

const (
	hot     = "hot"
	warm    = "warm"
	removed = "removed"
)

type Driver struct {
	root   string
	key    []byte
	mu     sync.Mutex
	slots  map[string]*slot
	closed bool
	wg     sync.WaitGroup
	lock   *os.File
}

type metadata struct {
	Spec  drivers.Spec `json:"spec"`
	Phase string       `json:"phase"`
}

type slot struct {
	mu       sync.Mutex
	dir      string
	meta     metadata
	server   *guestd.Server
	listener net.Listener
}

func New(root string, guestKey []byte) (*Driver, error) {
	if root == "" || len(guestKey) < 32 {
		return nil, api.ErrInvalid
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(abs, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&fs.ModeSymlink != 0 {
		return nil, api.ErrInvalid
	}
	// Windows temp roots may use the short spelling of a parent directory.
	// Resolve the configured directory once before deriving instance paths.
	actual, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, err
	}
	lock, err := lockRoot(filepath.Join(actual, ".mock.lock"))
	if err != nil {
		return nil, err
	}
	return &Driver{root: actual, key: append([]byte(nil), guestKey...), slots: make(map[string]*slot), lock: lock}, nil
}

// Close stops the in-process services. Persistent fixture disks and fencing
// records remain available to a later controller opened on the same root.
func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.mu.Unlock()
	d.wg.Wait()
	var err error
	for _, s := range d.slots {
		err = errors.Join(err, s.stop())
	}
	return errors.Join(err, d.lock.Close())
}

// claim serializes one logical sandbox and durably advances its fence before
// mutation. The generation-independent key rejects delayed calls after a move.
func (d *Driver) claim(ctx context.Context, spec drivers.Spec, create bool) (*slot, func(), error) {
	if err := spec.Validate(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	stable := spec
	stable.Generation = 1
	key := stable.InstanceID()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, nil, os.ErrClosed
	}
	s := d.slots[key]
	if s == nil {
		dir := filepath.Join(d.root, key)
		s = &slot{dir: dir}
		raw, err := os.ReadFile(filepath.Join(dir, "lifecycle.json"))
		switch {
		case err == nil:
			err = json.Unmarshal(raw, &s.meta)
			if err == nil && s.meta.Phase == removed {
				s.meta.Spec.Owner = spec.Owner
				s.meta.Spec.SandboxID = spec.SandboxID
				s.meta.Spec.NodeID = spec.NodeID
			}
			if err != nil || s.meta.Spec.Validate() != nil || s.meta.Spec.Owner != spec.Owner || s.meta.Spec.SandboxID != spec.SandboxID || s.meta.Spec.NodeID != spec.NodeID || (s.meta.Phase != hot && s.meta.Phase != warm && s.meta.Phase != removed) {
				d.mu.Unlock()
				return nil, nil, errors.New("invalid mock lifecycle record")
			}
		case errors.Is(err, os.ErrNotExist):
			if !create {
				d.mu.Unlock()
				return nil, nil, os.ErrNotExist
			}
			if err = os.MkdirAll(dir, 0700); err != nil {
				d.mu.Unlock()
				return nil, nil, err
			}
		default:
			d.mu.Unlock()
			return nil, nil, err
		}
		d.slots[key] = s
	}
	d.wg.Add(1)
	d.mu.Unlock()
	s.mu.Lock()
	unlock := func() { s.mu.Unlock(); d.wg.Done() }
	old := s.meta.Spec
	switch {
	case old.Generation == 0:
		if !create {
			unlock()
			return nil, nil, os.ErrNotExist
		}
	case spec.Generation < old.Generation || spec.Fence < old.Fence:
		unlock()
		return nil, nil, api.ErrConflict
	case spec.Generation > old.Generation:
		if !create || s.meta.Phase != removed {
			unlock()
			return nil, nil, api.ErrConflict
		}
	case spec.Security != old.Security:
		unlock()
		return nil, nil, api.ErrConflict
	case spec.Fence > old.Fence:
		if s.server != nil {
			if err := d.freeze(ctx, s, old); err != nil {
				unlock()
				return nil, nil, err
			}
			if err := s.stop(); err != nil {
				unlock()
				return nil, nil, err
			}
		}
		if err := s.save(spec, s.meta.Phase); err != nil {
			unlock()
			return nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, nil, err
	}
	return s, unlock, nil
}

func (s *slot) save(spec drivers.Spec, phase string) error {
	m := metadata{spec, phase}
	persisted := m
	if phase == removed {
		persisted.Spec.Owner = api.Scope{}
		persisted.Spec.SandboxID = ""
		persisted.Spec.NodeID = ""
	}
	f, err := os.CreateTemp(s.dir, ".lifecycle-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(persisted); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.dir, "lifecycle.json")); err != nil {
		return err
	}
	s.meta = m
	return syncRoot(s.dir)
}

func (s *slot) dataDir(spec drivers.Spec) string { return filepath.Join(s.dir, spec.InstanceID()) }

func (s *slot) discard(spec drivers.Spec) error {
	dir := s.dataDir(spec)
	// Published bundle directories are 0555. A non-root fixture process
	// needs owner write permission before removing their children on POSIX.
	err := filepath.WalkDir(filepath.Join(dir, "skills"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.Chmod(path, 0700)
		}
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(dir)
}

func (d *Driver) Boot(ctx context.Context, spec drivers.Spec, src io.Reader) error {
	s, unlock, err := d.claim(ctx, spec, true)
	if err != nil {
		return err
	}
	defer unlock()
	if spec.Generation == s.meta.Spec.Generation {
		switch s.meta.Phase {
		case removed:
			return api.ErrConflict
		case warm:
			return nil // duplicate boot cannot thaw an already paused guest
		case hot:
			return d.serve(s, spec)
		}
	}
	dir := s.dataDir(spec)
	// Only a previous, not-yet-committed staging attempt can own this path.
	// A live generation always has a lifecycle record (handled above).
	if err = s.discard(spec); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(s.dir, ".boot-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	volume := filepath.Join(stage, "portable")
	if err = os.Mkdir(volume, 0700); err != nil {
		return err
	}
	if src != nil {
		if err = snapshot.Unpack(ctx, src, volume, volumeLimits(spec)); err != nil {
			return err
		}
		if err = validateVolume(volume, spec); err != nil {
			return err
		}
	} else {
		if err = os.Mkdir(filepath.Join(volume, "workspace"), 0700); err != nil {
			return err
		}
	}
	if err = os.MkdirAll(filepath.Join(volume, ".lamp-state", "jobs"), 0700); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(stage, dir); err != nil {
		return err
	}
	if err = s.save(spec, hot); err != nil {
		return err
	}
	return d.serve(s, spec)
}

func volumeLimits(spec drivers.Spec) snapshot.Limits {
	// Permit receipt data in addition to the independently checked workspace.
	const archiveLimit = int64(5) << 30
	return snapshot.Limits{MaxBytes: min(archiveLimit, int64(spec.Security.DiskQuotaMB)<<20+64<<20)}
}

func validateVolume(root string, spec drivers.Spec) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || e.Name() != "workspace" && e.Name() != ".lamp-state" {
			return api.ErrInvalid
		}
	}
	work := filepath.Join(root, "workspace")
	if info, err := os.Stat(work); err != nil || !info.IsDir() {
		return api.ErrInvalid
	}
	remaining := int64(spec.Security.DiskQuotaMB) << 20
	if err = filepath.WalkDir(work, func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.Type().IsRegular() {
			info, err := e.Info()
			if err != nil {
				return err
			}
			remaining -= info.Size()
			if remaining < 0 {
				return api.ErrInvalid
			}
		}
		return nil
	}); err != nil {
		return err
	}
	private := filepath.Join(root, ".lamp-state")
	entries, err = os.ReadDir(private)
	if err != nil {
		return err
	}
	bound := false
	for _, e := range entries {
		switch {
		case (e.Name() == "jobs" || e.Name() == "shadow-cas" || e.Name() == "snapshot-receipts") && e.IsDir():
		case e.Name() == "session-index-v1.json" && e.Type().IsRegular():
			info, err := e.Info()
			if err != nil || info.Size() > 16<<20 {
				return api.ErrInvalid
			}
		case e.Name() == "instance" && e.Type().IsRegular():
			info, err := e.Info()
			if err != nil || info.Size() != int64(len(spec.DiskID())) {
				return api.ErrForbidden
			}
			data, err := os.ReadFile(filepath.Join(private, "instance"))
			if err != nil {
				return err
			}
			if string(data) != spec.DiskID() {
				return api.ErrForbidden
			}
			bound = true
		default:
			return fmt.Errorf("%w: unexpected private snapshot member", api.ErrInvalid)
		}
	}
	if !bound {
		return api.ErrForbidden
	}
	return nil
}

func (d *Driver) serve(s *slot, spec drivers.Spec) error {
	if s.server != nil {
		return nil
	}
	token, err := drivers.GuestToken(d.key, spec)
	if err != nil {
		return err
	}
	base := s.dataDir(spec)
	// The mock never executes a host program or connects to a host browser.
	volume := filepath.Join(base, "portable")
	for _, dir := range []string{"workspace", ".lamp-state"} {
		st, err := os.Lstat(filepath.Join(volume, dir))
		if err != nil || !st.IsDir() {
			return errors.New("mock volume is unavailable")
		}
	}
	// A cold snapshot contains only portable/. Bundles belong to this
	// compute generation and are rehydrated on first use after a cold move.
	skills := filepath.Join(base, "skills")
	server, err := guestd.New(context.Background(), guestd.Config{InstanceID: spec.InstanceID(), DiskID: spec.DiskID(), Token: token, Workspace: filepath.Join(volume, "workspace"), StateDir: filepath.Join(volume, ".lamp-state"), SkillDir: skills, WorkspaceQuotaBytes: int64(spec.Security.DiskQuotaMB) << 20})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		server.Close()
		return err
	}
	s.server, s.listener = server, listener
	go func() { _ = server.Serve(listener) }()
	return nil
}

func (s *slot) stop() error {
	if s.server == nil {
		return nil
	}
	err := s.server.Close()
	// Close also covers the brief interval before Serve registers its listener.
	_ = s.listener.Close()
	s.server, s.listener = nil, nil
	return err
}

func (d *Driver) Pause(ctx context.Context, spec drivers.Spec) error {
	s, unlock, err := d.claim(ctx, spec, false)
	if err != nil {
		return err
	}
	defer unlock()
	if s.meta.Phase == warm {
		return nil
	}
	if s.meta.Phase != hot {
		return api.ErrConflict
	}
	if err = d.serve(s, spec); err != nil {
		return err
	}
	if err = d.freeze(ctx, s, spec); err != nil {
		return err
	}
	if err = s.save(spec, warm); err != nil {
		// Avoid leaving a hot record pointing at a permanently frozen daemon.
		_ = s.stop()
		return err
	}
	return s.stop()
}

func (d *Driver) freeze(ctx context.Context, s *slot, spec drivers.Spec) error {
	token, err := drivers.GuestToken(d.key, spec)
	if err != nil {
		return err
	}
	addr := s.listener.Addr().String()
	client, err := guestd.NewClient(spec.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return (&net.Dialer{}).DialContext(ctx, "tcp4", addr) })
	if err != nil {
		return err
	}
	defer client.Close()
	return client.Quiesce(ctx)
}

func (d *Driver) Resume(ctx context.Context, spec drivers.Spec) error {
	s, unlock, err := d.claim(ctx, spec, false)
	if err != nil {
		return err
	}
	defer unlock()
	if s.meta.Phase == removed {
		return api.ErrConflict
	}
	if s.meta.Phase != hot {
		if err = s.save(spec, hot); err != nil {
			return err
		}
	}
	return d.serve(s, spec)
}

func (d *Driver) ExportWorkspace(ctx context.Context, spec drivers.Spec, dst io.Writer) error {
	s, unlock, err := d.claim(ctx, spec, false)
	if err != nil {
		return err
	}
	defer unlock()
	if s.meta.Phase != warm {
		return api.ErrConflict
	}
	return snapshot.Pack(ctx, filepath.Join(s.dataDir(spec), "portable"), dst, volumeLimits(spec))
}

func (d *Driver) Destroy(ctx context.Context, spec drivers.Spec) error {
	s, unlock, err := d.claim(ctx, spec, true)
	if err != nil {
		return err
	}
	defer unlock()
	if err = s.save(spec, removed); err != nil {
		return err
	}
	if err = s.stop(); err != nil {
		return err
	}
	return s.discard(spec)
}

func (d *Driver) DialGuest(ctx context.Context, spec drivers.Spec) (net.Conn, error) {
	s, unlock, err := d.claim(ctx, spec, false)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if s.meta.Phase != hot {
		return nil, api.ErrConflict
	}
	if err = d.serve(s, spec); err != nil {
		return nil, err
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp4", s.listener.Addr().String())
}
