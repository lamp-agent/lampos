package mcp

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type Server struct {
	backend      interop.Backend
	restoreTrace func(context.Context, string, string) context.Context
	store        SessionStore
	mu           sync.Mutex
	active       map[SessionRef]map[string]context.CancelFunc
}

func New(b interop.Backend) *Server { return NewWithTrace(b, nil) }

func NewWithTrace(b interop.Backend, restore func(context.Context, string, string) context.Context) *Server {
	return NewWithSessionStore(b, restore, nil)
}

func NewWithSessionStore(b interop.Backend, restore func(context.Context, string, string) context.Context, store SessionStore) *Server {
	if store == nil {
		store = NewMemorySessionStore()
	}
	return &Server{backend: b, restoreTrace: restore, store: store, active: make(map[SessionRef]map[string]context.CancelFunc)}
}

func opaqueHash(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

func sessionStatus(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, ErrSessionNotFound):
		return http.StatusNotFound
	case errors.Is(err, api.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, api.ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, api.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, api.ErrQuotaExceeded):
		return http.StatusTooManyRequests
	default:
		return http.StatusServiceUnavailable
	}
}

func (s *Server) notify(ctx context.Context, ref SessionRef, q request, exhausted bool) int {
	var cancelLease string
	err := s.store.Update(ctx, ref, func(m *Session) error {
		cancelLease = ""
		if exhausted && q.Method != "notifications/initialized" {
			return api.ErrQuotaExceeded
		}
		switch q.Method {
		case "notifications/initialized":
			if !only(q.Params, "_meta") {
				return api.ErrInvalid
			}
			m.Ready = true
		case "notifications/cancelled":
			rid, ok := identifier(q.Params["requestId"])
			if !ok || !only(q.Params, "_meta", "requestId", "reason") {
				return api.ErrInvalid
			}
			hash := opaqueHash(rid)
			if call, ok := m.Requests[hash]; ok {
				call.Canceled = true
				m.Requests[hash] = call
				cancelLease = call.Lease
			}
		default:
			if !m.Ready {
				return api.ErrInvalid
			}
		}
		return nil
	})
	if err != nil {
		return sessionStatus(err)
	}
	if cancelLease != "" {
		s.mu.Lock()
		if cancel := s.active[ref][cancelLease]; cancel != nil {
			cancel()
		}
		s.mu.Unlock()
	}
	return http.StatusAccepted
}

func (s *Server) terminate(ctx context.Context, ref SessionRef) int {
	if err := s.store.Delete(ctx, ref); err != nil {
		return sessionStatus(err)
	}
	s.mu.Lock()
	for _, cancel := range s.active[ref] {
		cancel()
	}
	s.mu.Unlock()
	return http.StatusNoContent
}

// A crashed replica's request reservations release independently of the
// handshake. Cancellation handles and request bodies never leave the host.
const reservationTTL = 15 * time.Second

func (s *Server) reserve(parent context.Context, ref SessionRef, q request) (context.Context, func(), int, int) {
	rid := "server-stream"
	if q.ID != nil {
		rid, _ = identifier(q.ID)
	}
	hash := opaqueHash(rid)
	call := Reservation{Lease: rand.Text()}
	if q.Token != nil {
		token, _ := identifier(q.Token)
		call.TokenHash = opaqueHash(token)
	}
	var expires time.Time
	var level int
	err := s.store.Update(parent, ref, func(m *Session) error {
		if !m.Ready && q.Method != "ping" {
			return api.ErrInvalid
		}
		now := time.Now()
		for id, other := range m.Requests {
			if !now.Before(other.Until) {
				delete(m.Requests, id)
			} else if id == hash || call.TokenHash != "" && call.TokenHash == other.TokenHash {
				return api.ErrConflict
			}
		}
		if len(m.Requests) >= maxInFlight {
			return api.ErrQuotaExceeded
		}
		if m.Requests == nil {
			m.Requests = make(map[string]Reservation)
		}
		call.Until = now.Add(reservationTTL)
		m.Requests[hash] = call
		expires, level = m.Expires, m.Level
		return nil
	})
	if err != nil {
		return nil, nil, 0, sessionStatus(err)
	}

	ctx, cancel := context.WithDeadline(parent, expires)
	s.mu.Lock()
	if s.active[ref] == nil {
		s.active[ref] = make(map[string]context.CancelFunc)
	}
	s.active[ref][call.Lease] = cancel
	s.mu.Unlock()

	// Polling the fenced reservation also observes DELETE or cancellation
	// issued on another replica. Losing shared authority stops a long read.
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(reservationTTL / 5)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				err := s.store.Update(ctx, ref, func(m *Session) error {
					r := m.Requests[hash]
					now := time.Now()
					if r.Lease != call.Lease || r.Canceled || !now.Before(r.Until) {
						return ErrSessionNotFound
					}
					r.Until = now.Add(reservationTTL)
					m.Requests[hash] = r
					return nil
				})
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, func() {
		cancel()
		<-done
		s.mu.Lock()
		delete(s.active[ref], call.Lease)
		if len(s.active[ref]) == 0 {
			delete(s.active, ref)
		}
		s.mu.Unlock()
		cleanup, stop := context.WithTimeout(context.WithoutCancel(parent), time.Second)
		defer stop()
		// A failed release is reclaimed by the short reservation deadline.
		_ = s.store.Update(cleanup, ref, func(m *Session) error {
			if m.Requests[hash].Lease == call.Lease {
				delete(m.Requests, hash)
			}
			return nil
		})
	}, level, 0
}

var levels = map[string]int{"debug": 0, "info": 1, "notice": 2, "warning": 3, "error": 4, "critical": 5, "alert": 6, "emergency": 7}

func (s *Server) setLevel(ctx context.Context, ref SessionRef, params fields) (any, *fault) {
	level, ok := levels[str(params["level"])]
	if !ok || !only(params, "level", "_meta") {
		return nil, invalidParams
	}
	if err := s.store.Update(ctx, ref, func(m *Session) error { m.Level = level; return nil }); err != nil {
		return nil, internalError
	}
	return object{}, nil
}
