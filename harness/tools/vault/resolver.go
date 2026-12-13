// Package vault leases personal OAuth credentials to trusted Runtime adapters.
// Provider transport and ciphertext persistence are supplied by the service.
package vault

import (
	"context"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// Request identifies an authorized tool invocation and its exact scope needs.
// The adapter supplies connection and scope requirements from trusted metadata.
type Request struct {
	Owner        api.Scope
	SessionID    string
	AgentID      string
	AgentVersion int
	ConnectionID string
	Provider     string
	Scopes       []string
}

type Connection struct {
	Scopes    []string
	ExpiresAt time.Time
	Revision  []byte
}

type Store interface {
	Current(context.Context, Request) (Connection, error)
	// Refresh rechecks expiry under a cross-process lock. It must persist only
	// if the scoped credential remains active and the owning user can write.
	Refresh(context.Context, Request, time.Time) error
	// Open returns caller-owned bytes and rejects a stale revision.
	Open(context.Context, Request, []byte) ([]byte, error)
}

type Policy func(context.Context, Request) ([]string, error)

type flightKey struct {
	owner        api.Scope
	connectionID string
	provider     string
}

type flight struct {
	done chan struct{}
	err  error
}

type Resolver struct {
	store  Store
	policy Policy
	now    func() time.Time

	mu      sync.Mutex
	flights map[flightKey]*flight
}

const maxRefreshFlights = 64
const refreshDeadline = 10 * time.Second
const refreshWindow = time.Minute
const leaseDeadline = 30 * time.Second

// This namespace belongs to Runtime's pinned MCP adapter. It is deliberately
// absent from the SaaS connector allowlist used for Agent blueprints.
var mcpProvider = regexp.MustCompile(`^mcp[.][a-z][a-z0-9-]{0,19}$`)

func NewResolver(store Store, policy Policy) *Resolver {
	return &Resolver{store: store, policy: policy, now: time.Now, flights: make(map[flightKey]*flight)}
}

// WithToken rechecks current scope before and after refresh. OAuth bearer
// credentials cannot be attenuated locally, so a token carrying any scope
// outside the blueprint grant is ineligible even if some scopes intersect.
// The callback must use the token only for the approved provider operation.
func (r *Resolver) WithToken(ctx context.Context, req Request, use func(context.Context, []byte) error) error {
	if r == nil || r.store == nil || r.policy == nil || use == nil || req.Owner.Validate() != nil ||
		req.ConnectionID == "" || req.SessionID == "" || !api.ValidAgentID(req.AgentID) || req.AgentVersion < 1 ||
		(!api.ValidConnectorProvider(req.Provider) && !mcpProvider.MatchString(req.Provider)) || len(req.Scopes) == 0 {
		return api.ErrInvalid
	}
	requested, err := api.NormalizeConnectorScopes(req.Scopes)
	if err != nil {
		return err
	}
	req.Scopes = requested
	ctx, cancel := context.WithTimeout(ctx, leaseDeadline)
	defer cancel()

	conn, err := r.authorized(ctx, req)
	if err != nil {
		return err
	}
	if !conn.ExpiresAt.IsZero() && !conn.ExpiresAt.After(r.now().Add(refreshWindow)) {
		if err := r.refresh(ctx, req); err != nil {
			return err
		}
		conn, err = r.authorized(ctx, req)
		if err != nil {
			return err
		}
	}
	if !conn.ExpiresAt.IsZero() && !conn.ExpiresAt.After(r.now()) {
		return api.ErrForbidden
	}
	if !conn.ExpiresAt.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, conn.ExpiresAt)
		defer stop()
	}
	token, err := r.store.Open(ctx, req, conn.Revision)
	if err != nil {
		return err
	}
	defer clear(token)
	allowed, err := r.policy(ctx, req)
	if err != nil {
		return err
	}
	if allowed == nil || !containsScopes(allowed, conn.Scopes) {
		return api.ErrForbidden
	}
	return use(ctx, token)
}

func (r *Resolver) authorized(ctx context.Context, req Request) (Connection, error) {
	allowed, err := r.policy(ctx, req)
	if err != nil {
		return Connection{}, err
	}
	if allowed == nil || !containsScopes(allowed, req.Scopes) {
		return Connection{}, api.ErrForbidden
	}
	conn, err := r.store.Current(ctx, req)
	if err != nil {
		return Connection{}, err
	}
	if !containsScopes(conn.Scopes, req.Scopes) || !containsScopes(allowed, conn.Scopes) {
		return Connection{}, api.ErrForbidden
	}
	return conn, nil
}

func containsScopes(allowed, required []string) bool {
	for _, scope := range required {
		if !slices.Contains(allowed, scope) {
			return false
		}
	}
	return true
}

func (r *Resolver) refresh(ctx context.Context, req Request) error {
	key := flightKey{req.Owner, req.ConnectionID, req.Provider}
	r.mu.Lock()
	if f := r.flights[key]; f != nil {
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.done:
			return f.err
		}
	}
	if len(r.flights) >= maxRefreshFlights {
		r.mu.Unlock()
		return api.ErrQuotaExceeded
	}
	f := &flight{done: make(chan struct{})}
	r.flights[key] = f
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, refreshDeadline)
	defer cancel()
	f.err = r.store.Refresh(ctx, req, r.now().Add(refreshWindow))
	r.mu.Lock()
	delete(r.flights, key)
	close(f.done)
	r.mu.Unlock()
	return f.err
}
