// Package routing locates owner-scoped, authenticated workspace read channels.
package routing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/redis/go-redis/v9"
)

const RouteTTL = 30 * time.Second
const Heartbeat = 10 * time.Second

var ErrDisconnected = errors.New("edge device disconnected")

type Route struct {
	Gateway    string `json:"gateway_id"`
	Generation string `json:"generation"`
}
type Directory interface {
	Lookup(context.Context, api.Scope, string) (Route, error)
	Replace(context.Context, api.Scope, string, Route, Route) (bool, error)
	Refresh(context.Context, api.Scope, string, Route) (bool, error)
	Remove(context.Context, api.Scope, string, Route) error
}

func routeKey(owner api.Scope, device string) string {
	b, _ := json.Marshal([]string{owner.TenantID, owner.UserID, device})
	h := sha256.Sum256(b)
	return "lamp:edge:route:" + hex.EncodeToString(h[:])
}

type entry struct {
	route   Route
	expires time.Time
}
type MemoryDirectory struct {
	mu     sync.Mutex
	routes map[string]entry
	now    func() time.Time
}

func NewMemoryDirectory() *MemoryDirectory {
	return &MemoryDirectory{routes: make(map[string]entry), now: time.Now}
}
func (m *MemoryDirectory) current(k string) Route {
	e := m.routes[k]
	if !e.expires.After(m.now()) {
		delete(m.routes, k)
		return Route{}
	}
	return e.route
}
func (m *MemoryDirectory) Lookup(ctx context.Context, owner api.Scope, device string) (Route, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return Route{}, err
	}
	if err := ctx.Err(); err != nil {
		return Route{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current(routeKey(owner, device)), nil
}
func (m *MemoryDirectory) Replace(ctx context.Context, owner api.Scope, device string, old, next Route) (bool, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := routeKey(owner, device)
	if m.current(k) != old {
		return false, nil
	}
	m.routes[k] = entry{next, m.now().Add(RouteTTL)}
	return true, nil
}
func (m *MemoryDirectory) Refresh(ctx context.Context, owner api.Scope, device string, at Route) (bool, error) {
	return m.Replace(ctx, owner, device, at, at)
}
func (m *MemoryDirectory) Remove(ctx context.Context, owner api.Scope, device string, at Route) error {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := routeKey(owner, device)
	if m.current(k) == at {
		delete(m.routes, k)
	}
	return nil
}

type ValkeyDirectory struct{ client redis.UniversalClient }

func NewValkeyDirectory(client redis.UniversalClient) *ValkeyDirectory {
	return &ValkeyDirectory{client: client}
}
func (v *ValkeyDirectory) Lookup(ctx context.Context, owner api.Scope, device string) (Route, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return Route{}, err
	}
	b, err := v.client.Get(ctx, routeKey(owner, device)).Bytes()
	if errors.Is(err, redis.Nil) {
		return Route{}, nil
	}
	if err != nil {
		return Route{}, err
	}
	var route Route
	if len(b) > 512 || json.Unmarshal(b, &route) != nil || !validRoute(route) {
		return Route{}, api.ErrInvalid
	}
	return route, nil
}

var swap = redis.NewScript(`
local old=redis.call('GET',KEYS[1]) or ''
if old~=ARGV[1] then return 0 end
if ARGV[2]=='' then redis.call('DEL',KEYS[1]) else redis.call('SET',KEYS[1],ARGV[2],'EX',ARGV[3]) end
return 1`)

func encoded(r Route) string {
	if r == (Route{}) {
		return ""
	}
	b, _ := json.Marshal(r)
	return string(b)
}
func (v *ValkeyDirectory) Replace(ctx context.Context, owner api.Scope, device string, old, next Route) (bool, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return false, err
	}
	n, err := swap.Run(ctx, v.client, []string{routeKey(owner, device)}, encoded(old), encoded(next), int(RouteTTL/time.Second)).Int()
	return n == 1, err
}
func (v *ValkeyDirectory) Refresh(ctx context.Context, owner api.Scope, device string, at Route) (bool, error) {
	return v.Replace(ctx, owner, device, at, at)
}
func (v *ValkeyDirectory) Remove(ctx context.Context, owner api.Scope, device string, at Route) error {
	_, err := v.Replace(ctx, owner, device, at, Route{})
	return err
}
