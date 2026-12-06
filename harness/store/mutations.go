package store

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// MutationStore fences speculative results only. An ineligible generation
// must never prevent a normal, authorized read. Always recheck the generation
// after joining a speculative computation, before publishing its result.
type MutationStore interface {
	MutationGeneration(context.Context, api.Scope, string) (generation uint64, usable bool, err error)
	BeginMutation(context.Context, api.Scope, string) (finish func(context.Context) error, err error)
	BeginJobMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string) error
	// BeginBoundedMutation is only for writers whose authority is guaranteed
	// to end at expiry. A remote job without such a bound must use BeginJobMutation.
	BeginBoundedMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string, expiry time.Time) error
	FinishJobMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string) error
}

type mutationState struct {
	generation uint64
	writers    map[[32]byte]time.Time
	timelines  int
}

func (m *Memory) mutationLocked(o api.Scope) *mutationState {
	if m.mutations == nil {
		m.mutations = make(map[api.Scope]*mutationState)
	}
	if m.mutations[o] == nil {
		m.mutations[o] = &mutationState{writers: make(map[[32]byte]time.Time)}
	}
	return m.mutations[o]
}

func (m *Memory) bumpMutationLocked(o api.Scope) {
	m.mutationLocked(o).generation++
}

func (m *Memory) MutationGeneration(ctx context.Context, o api.Scope, sid string) (uint64, bool, error) {
	if o.Validate() != nil || !validID(sid) {
		return 0, false, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, err := m.find(o, sid); err != nil {
		return 0, false, err
	}
	var gen uint64
	if state := m.mutations[o]; state != nil {
		gen = state.generation
		if state.timelines != 0 {
			return gen, false, nil
		}
		now := time.Now()
		for _, expiry := range state.writers {
			if expiry.IsZero() || now.Before(expiry) {
				return gen, false, nil
			}
		}
	}
	return gen, true, nil
}

func jobMutationHash(sid, key string) ([32]byte, error) {
	if !validID(sid) || key == "" || len(key) > 512 {
		return [32]byte{}, api.ErrInvalid
	}
	return sha256.Sum256([]byte(sid + ":" + key)), nil
}

func (m *Memory) changeMutation(ctx context.Context, o api.Scope, sid, key string, opening bool, expiry time.Time) error {
	digest, err := jobMutationHash(sid, key)
	if err != nil || o.Validate() != nil {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Explicit cleanup of an archived task is still an owner workspace write.
	if h := m.sessions[sid]; h == nil || h.session.Owner != o {
		return ErrNotFound
	}
	state := m.mutationLocked(o)
	if opening {
		now := time.Now()
		if !expiry.IsZero() && !expiry.After(now) {
			return api.ErrInvalid
		}
		for id, until := range state.writers {
			if !until.IsZero() && !until.After(now) {
				delete(state.writers, id)
				state.generation++
			}
		}
		if until, ok := state.writers[digest]; ok {
			if !until.IsZero() && (expiry.IsZero() || expiry.After(until)) {
				state.writers[digest] = expiry
			}
			return nil
		}
		state.writers[digest] = expiry
		state.generation++
	} else if _, ok := state.writers[digest]; ok {
		delete(state.writers, digest)
		state.generation++
	}
	return nil
}

func (m *Memory) BeginJobMutation(ctx context.Context, o api.Scope, sid, key string) error {
	return m.changeMutation(ctx, o, sid, key, true, time.Time{})
}

func (m *Memory) FinishJobMutation(ctx context.Context, o api.Scope, sid, key string) error {
	return m.changeMutation(ctx, o, sid, key, false, time.Time{})
}

func (m *Memory) BeginBoundedMutation(ctx context.Context, o api.Scope, sid, key string, expiry time.Time) error {
	if expiry.IsZero() {
		return api.ErrInvalid
	}
	return m.changeMutation(ctx, o, sid, key, true, expiry)
}

func beginMutation(ctx context.Context, db MutationStore, o api.Scope, sid string) (func(context.Context) error, error) {
	// A synchronous write owns an independent marker, even when it runs
	// under the same parent tool as another write. Durable jobs explicitly
	// use BeginJobMutation with their stable idempotency key instead.
	key := newID()
	if err := db.BeginJobMutation(ctx, o, sid, key); err != nil {
		return nil, err
	}
	return func(done context.Context) error {
		return db.FinishJobMutation(done, o, sid, key)
	}, nil
}

func (m *Memory) BeginMutation(ctx context.Context, o api.Scope, sid string) (func(context.Context) error, error) {
	return beginMutation(ctx, m, o, sid)
}

func (p *Postgres) BeginMutation(ctx context.Context, o api.Scope, sid string) (func(context.Context) error, error) {
	return beginMutation(ctx, p, o, sid)
}
