package mcp

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	SessionTTL   = 30 * time.Minute
	MaxSessions  = 4096
	MaxPerCaller = 32
	maxInFlight  = 16
)

var ErrSessionNotFound = errors.New("MCP session unavailable")

// SessionRef binds an opaque handle digest to the currently authenticated caller.
type SessionRef struct {
	Owner api.Scope
	Key   string
	ID    [32]byte
}

// Session contains only transport metadata. Requests are indexed by a digest
// of the RPC id and carry no caller-supplied content or cancellation functions.
type Session struct {
	Key      string
	Expires  time.Time
	Ready    bool
	Level    int
	Requests map[string]Reservation `json:",omitempty"`
}

type Reservation struct {
	Lease     string
	TokenHash string `json:",omitempty"`
	Until     time.Time
	Canceled  bool `json:",omitempty"`
}

// SessionStore serializes updates against expiry and deletion. The change
// callback may be retried on contention. A failed change never commits.
type SessionStore interface {
	Create(context.Context, SessionRef, Session) error
	Update(context.Context, SessionRef, func(*Session) error) error
	Delete(context.Context, SessionRef) error
}

type memorySessionStore struct {
	mu       sync.Mutex
	sessions map[SessionRef]Session
}

func NewMemorySessionStore() SessionStore {
	return &memorySessionStore{sessions: make(map[SessionRef]Session)}
}

func (m *memorySessionStore) Create(ctx context.Context, ref SessionRef, session Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	count := 0
	for r, entry := range m.sessions {
		if !now.Before(entry.Expires) {
			delete(m.sessions, r)
		} else if r.Key == ref.Key {
			count++
		}
	}
	if len(m.sessions) >= MaxSessions || count >= MaxPerCaller {
		return api.ErrQuotaExceeded
	}
	if _, exists := m.sessions[ref]; exists {
		return api.ErrConflict
	}
	m.sessions[ref] = session
	return nil
}

func (m *memorySessionStore) Update(ctx context.Context, ref SessionRef, change func(*Session) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	current, ok := m.sessions[ref]
	if !ok || !time.Now().Before(current.Expires) {
		delete(m.sessions, ref)
		return ErrSessionNotFound
	}
	current.Requests = maps.Clone(current.Requests)
	if err := change(&current); err != nil {
		return err
	}
	m.sessions[ref] = current
	return nil
}

func (m *memorySessionStore) Delete(ctx context.Context, ref SessionRef) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	current, ok := m.sessions[ref]
	delete(m.sessions, ref)
	if !ok || !time.Now().Before(current.Expires) {
		return ErrSessionNotFound
	}
	return nil
}
