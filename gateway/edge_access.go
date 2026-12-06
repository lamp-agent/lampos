package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/gateway/edgeregistry"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/redis/go-redis/v9"
)

const edgeRevocations = "lamp:edge:revocations:v1"
const edgeChallengeTTL = 45 * time.Second

type edgeNonce struct {
	device string
	until  time.Time
}
type edgeRate struct {
	n     int
	until time.Time
}
type edgeRevocation struct {
	Device       string
	Mount        string
	Owner        api.Scope `json:",omitzero"`
	Session      string    `json:",omitempty"`
	Generation   string    `json:",omitempty"`
	KeepRevision uint64    `json:",omitempty"`
}
type edgeConnection struct {
	device, mount   string
	owner           api.Scope
	session         string
	bindingRevision uint64
	cancel          context.CancelFunc
}
type edgeAccess struct {
	cache      *redis.Client
	now        func() time.Time
	jwks       json.RawMessage
	mu         sync.Mutex
	untilSweep time.Time
	nonces     map[string]edgeNonce
	rates      map[string]edgeRate
	links      map[string]edgeConnection
	closing    bool
	wg         sync.WaitGroup
	stop       context.CancelFunc
}

func newEdgeAccess(cache *redis.Client, keys []byte, now func() time.Time) *edgeAccess {
	return &edgeAccess{cache: cache, now: now, jwks: keys, nonces: make(map[string]edgeNonce), rates: make(map[string]edgeRate), links: make(map[string]edgeConnection)}
}

func (s *service) initEdgeRegistry(ctx context.Context) error {
	if !s.config.Edge.Enabled || (!s.roles.Gateway && !s.roles.Harness) {
		return nil
	}
	if s.config.Storage.Driver == "memory" {
		if !s.roles.Harness || !s.roles.Gateway || s.repo == nil {
			return errors.New("edge with memory storage requires embedded runtime and gateway")
		}
		s.edgeRegistry = edgeregistry.NewMemory(s.repo.Get)
	} else {
		db := s.db
		if db == nil {
			dsn := os.Getenv("LAMP_POSTGRES_DSN")
			if dsn == "" {
				return errors.New("edge registry requires LAMP_POSTGRES_DSN")
			}
			var err error
			db, err = pgpool.Open(ctx, dsn, 16, os.Getenv)
			if err != nil {
				return err
			}
			s.edgeDB = db
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if s.edgeDB != nil {
			if err := lifecycle.CheckSchema(probe, db, s.config.Storage.Driver); err != nil {
				return err
			}
		}
		if _, err := db.ExecContext(probe, "SELECT d.connection_id,m.capabilities,s.target_mount_id FROM edge_devices d,edge_workspace_mounts m,sessions s LIMIT 0"); err != nil {
			return fmt.Errorf("check edge registry schema: %w", err)
		}
		s.edgeRegistry = edgeregistry.NewPostgres(db)
	}
	if err := s.initEdgeRouting(ctx); err != nil {
		return err
	}
	if !s.roles.Gateway {
		return nil
	}
	keys, err := s.access.userAuthority.EdgePairingJWKS()
	if err != nil {
		return err
	}
	a := newEdgeAccess(s.cache, keys, s.config.Edge.proofTime)
	s.edgeAccess = a
	if s.cache != nil {
		// Subscribe before accepting links. Database-fenced calls and heartbeats
		// still detect revocation if an invalidation is lost during reconnection.
		subctx, cancel := context.WithCancel(ctx)
		a.stop = cancel
		pub, err := subscribeEdgeRevocations(subctx, s.cache)
		if err != nil {
			cancel()
			return err
		}
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			defer pub.Close()
			messages := pub.Channel()
			for {
				select {
				case <-subctx.Done():
					return
				case m, ok := <-messages:
					if !ok {
						return
					}
					var event edgeRevocation
					if len(m.Payload) <= 512 && json.Unmarshal([]byte(m.Payload), &event) == nil {
						a.disconnect(event)
					}
				}
			}
		}()
	}
	return nil
}

// A Valkey restart may interrupt the subscription handshake. Keep ingress
// closed until the server acknowledges this exact channel. A failed attempt
// never shares its connection or pushes the admission deadline forward.
func subscribeEdgeRevocations(ctx context.Context, cache *redis.Client) (*redis.PubSub, error) {
	probe, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	for attempt := 0; attempt < 3; attempt++ {
		if err := probe.Err(); err != nil {
			return nil, err
		}
		if attempt > 0 {
			select {
			case <-probe.Done():
				return nil, probe.Err()
			case <-time.After(time.Duration(attempt) * 50 * time.Millisecond):
			}
		}
		pub := cache.Subscribe(probe, edgeRevocations)
		msg, err := pub.ReceiveTimeout(probe, time.Second)
		sub, ok := msg.(*redis.Subscription)
		if err == nil && ok && sub.Kind == "subscribe" && sub.Channel == edgeRevocations && probe.Err() == nil {
			return pub, nil
		}
		_ = pub.Close()
	}
	return nil, errors.New("edge revocation subscription unavailable")
}

func (a *edgeAccess) close() {
	a.mu.Lock()
	a.closing = true
	for _, c := range a.links {
		c.cancel()
	}
	a.mu.Unlock()
	if a.stop != nil {
		a.stop()
	}
	a.wg.Wait()
}
func (a *edgeAccess) track(id string, c edgeConnection) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closing {
		return false
	}
	a.links[id] = c
	a.wg.Add(1)
	return true
}
func (a *edgeAccess) untrack(id string) {
	a.mu.Lock()
	delete(a.links, id)
	a.mu.Unlock()
	a.wg.Done()
}
func (a *edgeAccess) disconnect(v edgeRevocation) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, c := range a.links {
		if v.Device != "" && c.device == v.Device && (v.Mount == "" || c.mount == v.Mount) && (v.Generation == "" || v.Generation == id) ||
			v.Session != "" && c.owner == v.Owner && c.session == v.Session && (v.KeepRevision == 0 || c.bindingRevision < v.KeepRevision) {
			c.cancel()
		}
	}
}
func (a *edgeAccess) revoked(ctx context.Context, device, mount string) {
	a.publishRevocation(ctx, edgeRevocation{Device: device, Mount: mount})
}
func (a *edgeAccess) sessionRevoked(ctx context.Context, owner api.Scope, sid string) {
	a.publishRevocation(ctx, edgeRevocation{Owner: owner, Session: sid})
}
func (a *edgeAccess) publishRevocation(ctx context.Context, event edgeRevocation) {
	a.disconnect(event)
	if a.cache != nil {
		b, _ := json.Marshal(event)
		_ = a.cache.Publish(ctx, edgeRevocations, b).Err()
	}
}
func (a *edgeAccess) sweep(now time.Time) {
	if now.Before(a.untilSweep) {
		return
	}
	a.untilSweep = now.Add(time.Minute)
	for k, v := range a.nonces {
		if !now.Before(v.until) {
			delete(a.nonces, k)
		}
	}
	for k, v := range a.rates {
		if !now.Before(v.until) {
			delete(a.rates, k)
		}
	}
}

var edgeCount = redis.NewScript(`local n=redis.call("INCR",KEYS[1]); if n==1 then redis.call("EXPIRE",KEYS[1],60) end; return n`)

// Source addresses come from the transport. Untrusted forwarding headers never
// affect the accounting key.
func (a *edgeAccess) allow(r *http.Request, kind string, limit int) error {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}
	h := sha256.Sum256([]byte(ip))
	key := "lamp:edge:rate:" + kind + ":" + hex.EncodeToString(h[:16])
	if a.cache != nil {
		n, err := edgeCount.Run(r.Context(), a.cache, []string{key}).Int()
		if err != nil {
			return err
		}
		if n > limit {
			return api.ErrQuotaExceeded
		}
		return nil
	}
	now := a.now()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sweep(now)
	v := a.rates[key]
	if !now.Before(v.until) {
		if len(a.rates) >= 8192 {
			return api.ErrQuotaExceeded
		}
		v = edgeRate{until: now.Add(time.Minute)}
	}
	if v.n >= limit {
		return api.ErrQuotaExceeded
	}
	v.n++
	a.rates[key] = v
	return nil
}
func (a *edgeAccess) challenge(ctx context.Context, device string) (edge.Challenge, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return edge.Challenge{}, err
	}
	now := a.now()
	expires := now.Add(edgeChallengeTTL)
	out := edge.Challenge{Nonce: base64.RawURLEncoding.EncodeToString(b[:]), ExpiresAt: expires.UTC()}
	if a.cache != nil {
		ok, err := a.cache.SetNX(ctx, "lamp:edge:nonce:"+out.Nonce, device, edgeChallengeTTL).Result()
		if err != nil {
			return edge.Challenge{}, err
		}
		if !ok {
			return edge.Challenge{}, api.ErrConflict
		}
		return out, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sweep(now)
	if len(a.nonces) >= 16384 {
		return edge.Challenge{}, api.ErrQuotaExceeded
	}
	a.nonces[out.Nonce] = edgeNonce{device, expires}
	return out, nil
}

var consumeEdgeNonce = redis.NewScript(`if redis.call("GET",KEYS[1])==ARGV[1] then return redis.call("DEL",KEYS[1]) end; return 0`)

func (a *edgeAccess) consume(ctx context.Context, device, nonce string) error {
	if a.cache != nil {
		n, err := consumeEdgeNonce.Run(ctx, a.cache, []string{"lamp:edge:nonce:" + nonce}, device).Int()
		if err != nil {
			return err
		}
		if n != 1 {
			return api.ErrForbidden
		}
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	v := a.nonces[nonce]
	if v.device != device || !a.now().Before(v.until) {
		return api.ErrForbidden
	}
	delete(a.nonces, nonce)
	return nil
}
