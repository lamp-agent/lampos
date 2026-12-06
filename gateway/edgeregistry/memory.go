package edgeregistry

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"sort"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
)

type pendingPair struct {
	pairRecord
	owner api.Scope
}
type memoryDevice struct {
	edge.Device
	owner                      api.Scope
	key                        []byte
	gateway, conn, activeMount string
	expires                    time.Time
	mounts                     map[string]edge.Mount
}
type ownedSession struct {
	owner   api.Scope
	session string
}
type memory struct {
	mu                  sync.Mutex
	getSession          func(context.Context, api.Scope, string) (harness.Session, error)
	pairs               map[string]*pendingPair
	codes               map[string]*pendingPair
	byID                map[string]*memoryDevice
	bindings            map[ownedSession]sessionBinding
	lastBindingRevision uint64
}

// NewMemory takes the canonical owner/session lookup. A nil lookup denies bindings.
func NewMemory(getSession func(context.Context, api.Scope, string) (harness.Session, error)) edge.Registry {
	return &registry{backend: &memory{getSession: getSession, pairs: make(map[string]*pendingPair), codes: make(map[string]*pendingPair), byID: make(map[string]*memoryDevice), bindings: make(map[ownedSession]sessionBinding)}}
}

func (m *memory) nativeSession(ctx context.Context, o api.Scope, id string) bool {
	if m.getSession == nil {
		return false
	}
	s, err := m.getSession(ctx, o, id)
	return err == nil && s.ID == id && s.Owner == o && s.AppID == "" && s.ParentSessionID == ""
}
func (m *memory) savePair(ctx context.Context, p pairRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	for k, entry := range m.pairs {
		if !entry.ExpiresAt.After(now) {
			delete(m.pairs, k)
			delete(m.codes, string(entry.UserHash))
		}
	}
	if len(m.pairs) >= 4096 {
		return api.ErrQuotaExceeded
	}
	if m.codes[string(p.UserHash)] != nil || m.pairs[string(p.HandleHash)] != nil {
		return api.ErrConflict
	}
	p.PublicKey = bytes.Clone(p.PublicKey)
	entry := &pendingPair{pairRecord: p}
	m.pairs[string(p.HandleHash)] = entry
	m.codes[string(p.UserHash)] = entry
	return nil
}
func (m *memory) currentPair(o api.Scope, hash []byte) (*pendingPair, error) {
	p := m.codes[string(hash)]
	if p == nil || !p.ExpiresAt.After(time.Now()) || (p.owner != (api.Scope{}) && p.owner != o) {
		return nil, api.ErrForbidden
	}
	if d := m.byID[p.DeviceID]; d != nil && d.Status != edge.Active {
		return nil, api.ErrForbidden
	}
	return p, nil
}

func (m *memory) pairInfo(_ context.Context, o api.Scope, hash []byte) (edge.PairInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, err := m.currentPair(o, hash)
	if err != nil {
		return edge.PairInfo{}, err
	}
	return edge.PairInfo{DeviceName: p.DeviceName, OSArch: p.OSArch, ExpiresAt: p.ExpiresAt, Fingerprint: fingerprint(p.PublicKey)}, nil
}
func (m *memory) approvePair(_ context.Context, o api.Scope, hash []byte, fp string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, err := m.currentPair(o, hash)
	if err != nil || fingerprint(p.PublicKey) != fp {
		return api.ErrForbidden
	}
	p.owner = o
	return nil
}
func (m *memory) pollPair(_ context.Context, hash, proof, sig []byte) (edge.PairResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.pairs[string(hash)]
	if p == nil || !p.ExpiresAt.After(time.Now()) || !ed25519.Verify(p.PublicKey, proof, sig) {
		return edge.PairResult{}, api.ErrForbidden
	}
	if p.owner == (api.Scope{}) {
		return edge.PairResult{Status: edge.Pending}, nil
	}
	// Keep the immutable ticket through its original expiry. A retried
	// signed poll can recover a lost response without activating a second key.
	d := m.byID[p.DeviceID]
	if d == nil {
		for _, other := range m.byID {
			if bytes.Equal(other.key, p.PublicKey) {
				return edge.PairResult{}, api.ErrConflict
			}
		}
		m.byID[p.DeviceID] = &memoryDevice{Device: edge.Device{DeviceID: p.DeviceID, DeviceName: p.DeviceName, OSArch: p.OSArch, Status: edge.Active}, owner: p.owner, key: bytes.Clone(p.PublicKey), mounts: make(map[string]edge.Mount)}
	} else if d.Status != edge.Active || d.owner != p.owner || !bytes.Equal(d.key, p.PublicKey) {
		return edge.PairResult{}, api.ErrForbidden
	}
	return edge.PairResult{Status: edge.Approved, DeviceID: p.DeviceID, TenantID: p.owner.TenantID, UserID: p.owner.UserID}, nil
}
func (d *memoryDevice) online(now time.Time) bool {
	return d.Status == edge.Active && d.conn != "" && d.expires.After(now)
}
func (m *memory) devices(_ context.Context, o api.Scope) ([]edge.Device, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]edge.Device, 0)
	now := time.Now()
	for _, d := range m.byID {
		if d.owner != o {
			continue
		}
		view := d.Device
		if d.LastSeenAt != nil {
			seen := *d.LastSeenAt
			view.LastSeenAt = &seen
		}
		view.Online = d.online(now)
		view.Mounts = make([]edge.Mount, 0, len(d.mounts))
		for _, mount := range d.mounts {
			mount.Capabilities = copyCapabilities(mount.Capabilities)
			mount.Online = view.Online && mount.Status == edge.Active && d.activeMount == mount.MountID
			view.Mounts = append(view.Mounts, mount)
		}
		sort.Slice(view.Mounts, func(i, j int) bool { return view.Mounts[i].MountID < view.Mounts[j].MountID })
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DeviceID < out[j].DeviceID })
	return out, nil
}
func (m *memory) clearBindings(o api.Scope, id, mount string) {
	for k, b := range m.bindings {
		t := b.target
		if k.owner == o && t.DeviceID == id && (mount == "" || t.MountID == mount) {
			delete(m.bindings, k)
		}
	}
}
func (m *memory) revoke(_ context.Context, o api.Scope, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.byID[id]
	if d == nil || d.owner != o {
		return api.ErrForbidden
	}
	d.Status = edge.Revoked
	d.conn = ""
	d.gateway = ""
	d.activeMount = ""
	for k, mount := range d.mounts {
		mount.Status = edge.Revoked
		d.mounts[k] = mount
	}
	m.clearBindings(o, id, "")
	return nil
}
func (m *memory) identity(_ context.Context, id string) (edge.Identity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.byID[id]
	if d == nil || d.Status != edge.Active {
		return edge.Identity{}, api.ErrForbidden
	}
	identity := edge.Identity{Owner: d.owner, PublicKey: bytes.Clone(d.key)}
	if d.online(time.Now()) {
		identity.GatewayID = d.gateway
		identity.ConnectionID = d.conn
		identity.MountID = d.activeMount
		identity.Capabilities = copyCapabilities(d.mounts[d.activeMount].Capabilities)
	}
	return identity, nil
}
func (m *memory) mount(_ context.Context, o api.Scope, id string, spec edge.MountSpec) (edge.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.byID[id]
	if d == nil || d.owner != o || d.Status != edge.Active {
		return edge.Mount{}, api.ErrForbidden
	}
	k := edge.MountID(id, spec.Alias)
	existing, ok := d.mounts[k]
	if ok {
		if existing.Status != edge.Active {
			return edge.Mount{}, api.ErrForbidden
		}
		if existing.RootPathDisplay != spec.RootPathDisplay {
			return edge.Mount{}, api.ErrConflict
		}
		if !sameCapabilities(existing.Capabilities, spec.Capabilities) && d.activeMount == k {
			d.conn, d.gateway, d.activeMount = "", "", ""
		}
		existing.MountSpec = spec
		d.mounts[k] = existing
		existing.Capabilities = copyCapabilities(existing.Capabilities)
		existing.Online = d.online(time.Now()) && d.activeMount == k
		return existing, nil
	}
	v := edge.Mount{MountID: k, DeviceID: id, MountSpec: spec, Status: edge.Active}
	d.mounts[k] = v
	v.Capabilities = copyCapabilities(v.Capabilities)
	return v, nil
}

func (m *memory) mountCapabilities(_ context.Context, o api.Scope, t edge.Target) (edge.Capabilities, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.canBind(o, t); err != nil {
		return edge.Capabilities{}, err
	}
	return copyCapabilities(m.byID[t.DeviceID].mounts[t.MountID].Capabilities), nil
}
func (m *memory) revokeMount(_ context.Context, o api.Scope, id, k string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.byID[id]
	if d == nil || d.owner != o {
		return api.ErrForbidden
	}
	v, ok := d.mounts[k]
	if !ok {
		return api.ErrForbidden
	}
	v.Status = edge.Revoked
	d.mounts[k] = v
	if d.activeMount == k {
		d.conn = ""
		d.gateway = ""
		d.activeMount = ""
	}
	m.clearBindings(o, id, k)
	return nil
}
func (m *memory) canBind(o api.Scope, t edge.Target) error {
	if t == (edge.Target{}) {
		return nil
	}
	d := m.byID[t.DeviceID]
	if d == nil || d.owner != o || d.Status != edge.Active || d.mounts[t.MountID].Status != edge.Active {
		return api.ErrForbidden
	}
	if d.online(time.Now()) && d.activeMount != t.MountID {
		return api.ErrConflict
	}
	return nil
}
func (m *memory) bind(ctx context.Context, o api.Scope, s string, t edge.Target) error {
	if !m.nativeSession(ctx, o, s) {
		return api.ErrForbidden
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.canBind(o, t); err != nil {
		return err
	}
	k := ownedSession{o, s}
	if t == (edge.Target{}) {
		delete(m.bindings, k)
	} else if m.bindings[k].target != t {
		m.lastBindingRevision++
		m.bindings[k] = sessionBinding{target: t, revision: m.lastBindingRevision}
	}
	return nil
}
func (m *memory) binding(ctx context.Context, o api.Scope, s string) (sessionBinding, error) {
	if !m.nativeSession(ctx, o, s) {
		return sessionBinding{}, api.ErrForbidden
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.bindings[ownedSession{o, s}]
	if err := m.canBind(o, b.target); err != nil {
		return sessionBinding{}, err
	}
	return b, nil
}
func (m *memory) presence(_ context.Context, o api.Scope, id, gateway, conn, mount string, expires time.Time, action string, caps edge.Capabilities) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.byID[id]
	if d == nil || d.owner != o || d.Status != edge.Active || d.mounts[mount].Status != edge.Active {
		return api.ErrForbidden
	}
	now := time.Now().UTC()
	if action == "connect" && !sameCapabilities(d.mounts[mount].Capabilities, caps) {
		return api.ErrForbidden
	}
	if action != "connect" && (d.gateway != gateway || d.conn != conn || d.activeMount != mount || !d.online(now)) {
		return api.ErrConflict
	}
	if action == "disconnect" {
		d.conn = ""
		d.gateway = ""
		d.activeMount = ""
		d.expires = time.Time{}
	} else {
		d.gateway = gateway
		d.conn = conn
		d.activeMount = mount
		d.expires = expires
	}
	d.LastSeenAt = &now
	return nil
}
