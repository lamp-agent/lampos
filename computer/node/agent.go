// Package node operates an immutable sandbox generation on its assigned host.
package node

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/skillcache"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

type Config struct {
	ID, StateDir      string
	GuestKey          []byte
	Personal, Workers drivers.HypervisorDriver
	Archive           *snapshot.Archive
	BundleSource      skillcache.Source
	SkillCacheBytes   int64
	WorkerSecurity    security.SandboxSecuritySpec
}
type Agent struct {
	bundles   *skillcache.Cache
	cfg       Config
	lockFile  *os.File
	mu        sync.Mutex
	closed    bool
	ops       sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
	active    atomic.Int64
	conns     map[string]map[*boundConn]struct{}
	locks     map[string]*entryLock
}
type entryLock struct {
	refs int
	gate chan struct{}
}
type entry struct {
	Spec   drivers.Spec  `json:"spec"`
	Phase  string        `json:"phase"`
	Backup *snapshot.Ref `json:"backup,omitempty"`
}

func New(c Config) (*Agent, error) {
	if c.ID == "" || c.StateDir == "" || len(c.GuestKey) < 32 || c.Personal == nil || c.Workers == nil || c.Archive == nil {
		return nil, api.ErrInvalid
	}
	var err error
	c.WorkerSecurity, err = c.WorkerSecurity.Normalize()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(c.StateDir, 0700); err != nil {
		return nil, err
	}
	f, err := lockDir(filepath.Join(c.StateDir, "node.lock"))
	if err != nil {
		return nil, fmt.Errorf("acquire exclusive node directory: %w", err)
	}
	a := &Agent{cfg: c, lockFile: f, locks: make(map[string]*entryLock), conns: make(map[string]map[*boundConn]struct{})}
	err = filepath.WalkDir(c.StateDir, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == filepath.Clean(c.StateDir) {
			return nil
		}
		if d.IsDir() {
			base := d.Name()
			if filepath.Dir(name) != filepath.Clean(c.StateDir) || len(base) != 2 {
				return fs.SkipDir
			}
			if _, err := hex.DecodeString(base); err != nil {
				return fs.SkipDir
			}
			return nil
		}
		if filepath.Dir(name) == filepath.Clean(c.StateDir) || filepath.Ext(name) != ".json" {
			return nil
		}
		b, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		var e entry
		if json.Unmarshal(b, &e) != nil {
			return errors.New("invalid node inventory")
		}
		// Keep only the node ID and the one-way instance ID in the filename.
		if e.Phase == "dead" && e.Spec == (drivers.Spec{NodeID: c.ID}) && e.Backup == nil {
			id := d.Name()[:len(d.Name())-len(".json")]
			if _, err := hex.DecodeString(id); err != nil || len(id) != 64 || filepath.Base(filepath.Dir(name)) != id[:2] {
				return errors.New("invalid node tombstone")
			}
			return nil
		}
		if e.Spec.NodeID != c.ID || e.Spec.Validate() != nil || d.Name() != e.Spec.InstanceID()+".json" || filepath.Base(filepath.Dir(name)) != e.Spec.InstanceID()[:2] {
			return errors.New("invalid node inventory")
		}
		a.active.Add(hot(e.Phase))
		return nil
	})
	if err == nil && c.BundleSource != nil {
		a.bundles, err = skillcache.New(filepath.Join(c.StateDir, "skill-cache"), c.SkillCacheBytes, c.BundleSource)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return a, nil
}
func hot(phase string) int64 {
	switch phase {
	case "hot", "booting", "resuming", "pausing":
		return 1
	}
	return 0
}
func (a *Agent) ActiveSandboxes(ctx context.Context) (int, error) {
	return int(a.active.Load()), ctx.Err()
}

type boundConn struct {
	net.Conn
	agent *Agent
	id    string
	once  sync.Once
}

func (c *boundConn) Close() error {
	var err error
	c.once.Do(func() {
		a := c.agent
		a.mu.Lock()
		delete(a.conns[c.id], c)
		if len(a.conns[c.id]) == 0 {
			delete(a.conns, c.id)
		}
		a.mu.Unlock()
		err = c.Conn.Close()
	})
	return err
}
func (a *Agent) disconnect(id string) {
	a.mu.Lock()
	set := a.conns[id]
	delete(a.conns, id)
	a.mu.Unlock()
	for c := range set {
		c.Close()
	}
}
func (a *Agent) Close() error {
	a.closeOnce.Do(func() {
		a.mu.Lock()
		a.closed = true
		ids := make([]string, 0, len(a.conns))
		for id := range a.conns {
			ids = append(ids, id)
		}
		a.mu.Unlock()
		for _, id := range ids {
			a.disconnect(id)
		}
		if a.bundles != nil {
			a.bundles.Close()
		}
		a.ops.Wait()
		a.closeErr = a.lockFile.Close()
	})
	return a.closeErr
}
func (a *Agent) NodeID() string { return a.cfg.ID }
func (a *Agent) WorkerSpec(id string) (drivers.Spec, error) {
	s := drivers.Spec{Owner: api.Scope{TenantID: "lamp-internal-pool", UserID: a.cfg.ID}, SandboxID: "worker-" + id, NodeID: a.cfg.ID, Generation: 1, Fence: 1, Security: a.cfg.WorkerSecurity}
	if id == "" {
		return drivers.Spec{}, api.ErrInvalid
	}
	return s, s.Validate()
}
func (a *Agent) PrepareWorker(ctx context.Context, nodeID, id string) error {
	if nodeID != a.cfg.ID {
		return api.ErrForbidden
	}
	s, err := a.WorkerSpec(id)
	if err != nil {
		return err
	}
	return a.Boot(ctx, s, nil)
}
func (a *Agent) DestroyWorker(ctx context.Context, nodeID, id string) error {
	if nodeID != a.cfg.ID {
		return api.ErrForbidden
	}
	s, err := a.WorkerSpec(id)
	if err != nil {
		return err
	}
	s.Fence++
	return a.Destroy(ctx, s)
}
func (a *Agent) driver(s drivers.Spec) drivers.HypervisorDriver {
	if s.Owner == (api.Scope{TenantID: "lamp-internal-pool", UserID: a.cfg.ID}) && len(s.SandboxID) > 7 && s.SandboxID[:7] == "worker-" {
		return a.cfg.Workers
	}
	return a.cfg.Personal
}
func (a *Agent) lock(ctx context.Context, id string) (func(), error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil, net.ErrClosed
	}
	l := a.locks[id]
	if l == nil {
		l = &entryLock{gate: make(chan struct{}, 1)}
		a.locks[id] = l
	}
	l.refs++
	a.ops.Add(1)
	a.mu.Unlock()
	drop := func() {
		defer a.ops.Done()
		a.mu.Lock()
		defer a.mu.Unlock()
		l.refs--
		if l.refs == 0 {
			delete(a.locks, id)
		}
	}
	select {
	case l.gate <- struct{}{}:
		return func() { <-l.gate; drop() }, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}
func persist(path string, e *entry) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".fence-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(e)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

// Both the high-water mark and the intended phase are durable before a host
// mutation. A delayed command cannot resurrect a retired generation.
func (a *Agent) visit(ctx context.Context, s drivers.Spec, advance bool, fn func(*entry, func() error) error) error {
	if err := s.Validate(); err != nil {
		return err
	}
	if s.NodeID != a.cfg.ID {
		return api.ErrForbidden
	}
	id := s.InstanceID()
	release, err := a.lock(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	path := filepath.Join(a.cfg.StateDir, id[:2], id+".json")
	var e entry
	b, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(b, &e); err != nil {
			return fmt.Errorf("read node fence: %w", err)
		}
		if e.Phase == "dead" {
			// Never persist owner information again, including for higher fences.
			return fn(&e, func() error { return api.ErrConflict })
		}
		if e.Spec.InstanceID() != id || e.Spec.ArchiveEpoch != s.ArchiveEpoch || e.Spec.Security != s.Security || e.Spec.Fence > s.Fence {
			return api.ErrConflict
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	oldPhase := e.Phase
	save := func() error {
		if err := persist(path, &e); err != nil {
			return err
		}
		a.active.Add(hot(e.Phase) - hot(oldPhase))
		if oldPhase == "hot" && e.Phase != "hot" {
			a.disconnect(id)
		}
		oldPhase = e.Phase
		return nil
	}
	if s.Fence != e.Spec.Fence {
		if !advance {
			return api.ErrConflict
		}
		a.disconnect(id)
		e.Spec = s
		if err := save(); err != nil {
			return err
		}
	}
	return fn(&e, save)
}
func (a *Agent) Boot(ctx context.Context, s drivers.Spec, ref *snapshot.Ref) error {
	return a.visit(ctx, s, true, func(e *entry, save func() error) error {
		switch e.Phase {
		case "hot":
			return nil
		case "", "booting":
		default:
			return api.ErrConflict
		}
		if err := defcon.CheckWrite(); err != nil {
			return err
		}
		e.Phase = "booting"
		if err := save(); err != nil {
			return err
		}
		var input io.Reader
		if ref != nil {
			verified, err := a.cfg.Archive.Open(ctx, s.Owner, s.ArchiveID(), *ref)
			if err != nil {
				return err
			}
			defer verified.Close()
			input = verified
		}
		if err := a.driver(s).Boot(ctx, s, input); err != nil {
			return err
		}
		e.Phase = "hot"
		return save()
	})
}
func (a *Agent) Pause(ctx context.Context, s drivers.Spec) error {
	return a.transition(ctx, s, "hot", "warm", "pausing", a.driver(s).Pause)
}
func (a *Agent) Resume(ctx context.Context, s drivers.Spec) error {
	return a.transition(ctx, s, "warm", "hot", "resuming", a.driver(s).Resume)
}
func (a *Agent) transition(ctx context.Context, s drivers.Spec, from, to, during string, op func(context.Context, drivers.Spec) error) error {
	return a.visit(ctx, s, true, func(e *entry, save func() error) error {
		if e.Phase == to {
			return nil
		}
		if to == "hot" {
			if err := defcon.CheckWrite(); err != nil {
				return err
			}
		}
		if e.Phase != from && e.Phase != during {
			return api.ErrConflict
		}
		e.Phase = during
		e.Backup = nil
		if err := save(); err != nil {
			return err
		}
		if err := op(ctx, s); err != nil {
			return err
		}
		e.Phase = to
		return save()
	})
}
func (a *Agent) Backup(ctx context.Context, s drivers.Spec) (r snapshot.Ref, err error) {
	err = a.visit(ctx, s, true, func(e *entry, save func() error) error {
		if e.Phase != "warm" {
			return api.ErrConflict
		}
		if e.Backup != nil {
			verifyErr := a.cfg.Archive.Verify(ctx, s.Owner, s.ArchiveID(), *e.Backup)
			if verifyErr == nil {
				r = *e.Backup
				return nil
			}
			if !errors.Is(verifyErr, snapshot.ErrObjectMismatch) {
				return verifyErr
			}
		}
		rd, wr := io.Pipe()
		done := make(chan error, 1)
		go func() { err := a.driver(s).ExportWorkspace(ctx, s, wr); wr.CloseWithError(err); done <- err }()
		r, err = a.cfg.Archive.Save(ctx, s.Owner, s.ArchiveID(), rd)
		rd.CloseWithError(err)
		if err = errors.Join(err, <-done); err != nil {
			return err
		}
		if err = a.cfg.Archive.Verify(ctx, s.Owner, s.ArchiveID(), r); err != nil {
			return err
		}
		e.Backup = &r
		return save()
	})
	if err != nil {
		return snapshot.Ref{}, err
	}
	return r, nil
}
func (a *Agent) Destroy(ctx context.Context, s drivers.Spec) error {
	return a.visit(ctx, s, true, func(e *entry, save func() error) error {
		if e.Phase == "dead" {
			return nil
		}
		if e.Phase != "" {
			e.Phase = "deleting"
			if err := save(); err != nil {
				return err
			}
			if err := a.driver(s).Destroy(ctx, s); err != nil {
				return err
			}
		}
		*e = entry{Phase: "dead", Spec: drivers.Spec{NodeID: s.NodeID}}
		return save()
	})
}
func (a *Agent) Token(ctx context.Context, s drivers.Spec) (token string, err error) {
	err = a.visit(ctx, s, false, func(e *entry, _ func() error) error {
		if e.Phase != "hot" {
			return api.ErrConflict
		}
		token, err = drivers.GuestToken(a.cfg.GuestKey, s)
		return err
	})
	return
}
func (a *Agent) DialGuest(ctx context.Context, s drivers.Spec) (c net.Conn, err error) {
	err = a.visit(ctx, s, false, func(e *entry, _ func() error) error {
		if e.Phase != "hot" {
			return api.ErrConflict
		}
		raw, err := a.driver(s).DialGuest(ctx, s)
		if err != nil {
			return err
		}
		id := s.InstanceID()
		bound := &boundConn{Conn: raw, agent: a, id: id}
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			raw.Close()
			return net.ErrClosed
		}
		if a.conns[id] == nil {
			a.conns[id] = make(map[*boundConn]struct{})
		}
		a.conns[id][bound] = struct{}{}
		a.mu.Unlock()
		c = bound
		return nil
	})
	return
}
func (a *Agent) Guest(ctx context.Context, s drivers.Spec) (*guestd.Client, error) {
	token, err := a.Token(ctx, s)
	if err != nil {
		return nil, err
	}
	return guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return a.DialGuest(ctx, s) })
}
func (a *Agent) Activity(ctx context.Context, s drivers.Spec) (drivers.Activity, error) {
	c, err := a.Guest(ctx, s)
	if err != nil {
		return drivers.Activity{}, err
	}
	defer c.Close()
	v, err := c.Activity(ctx)
	return drivers.Activity{Active: v.Active > 0, LastActivity: v.LastActivity}, err
}
