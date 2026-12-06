// Package preview serves short-lived, origin-isolated sandbox applications.
package preview

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var errTicket = errors.New("preview ticket unavailable")

type Tickets interface {
	Put(context.Context, string, string, time.Time) error
	Get(context.Context, string) (string, error)
}

func Label(raw string) string {
	d := sha256.Sum256([]byte(raw))
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(d[:]))
}

type RedisTickets struct{ Client *redis.Client }

func (s RedisTickets) Put(ctx context.Context, id, token string, exp time.Time) error {
	ttl := time.Until(exp)
	if ttl <= 0 {
		return errTicket
	}
	return s.Client.Set(ctx, "lamp:preview:"+id, token, ttl).Err()
}
func (s RedisTickets) Get(ctx context.Context, id string) (string, error) {
	return s.Client.Get(ctx, "lamp:preview:"+id).Result()
}

type ticket struct {
	raw     string
	expires time.Time
}
type MemoryTickets struct {
	mu        sync.Mutex
	byID      map[string]ticket
	nextSweep time.Time
}

func (s *MemoryTickets) Put(_ context.Context, id, raw string, exp time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if !exp.After(now) {
		return errTicket
	}
	if s.byID == nil {
		s.byID = make(map[string]ticket)
	}
	if !now.Before(s.nextSweep) {
		for k, v := range s.byID {
			if !v.expires.After(now) {
				delete(s.byID, k)
			}
		}
		s.nextSweep = now.Add(time.Minute)
	}
	if len(s.byID) >= 4096 {
		return errTicket
	}
	s.byID[id] = ticket{raw, exp}
	return nil
}
func (s *MemoryTickets) Get(_ context.Context, id string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.byID[id]
	if !ok || !v.expires.After(time.Now()) {
		delete(s.byID, id)
		return "", errTicket
	}
	return v.raw, nil
}
