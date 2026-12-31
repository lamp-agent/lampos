package artifacts

import (
	"bytes"
	"context"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

type scopedID struct {
	owner       api.Scope
	session, id string
}

type memory struct {
	mu            sync.RWMutex
	objects       map[string][]byte
	refs          map[scopedID]Record
	generated     map[scopedID]struct{ request, id string }
	mediaReceipts map[scopedID]bool
}

// NewMemory creates an isolated, owner- and session-namespaced test fixture.
func NewMemory() *Repository { return NewMemoryWithSessions(nil) }

// NewMemoryWithSessions authorizes against the application's session repository.
func NewMemoryWithSessions(sessions SessionLookup) *Repository {
	m := &memory{objects: make(map[string][]byte), refs: make(map[scopedID]Record)}
	return &Repository{blobs: m, metadata: m, sessions: sessions}
}

func (m *memory) Put(ctx context.Context, key, mime string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.objects[key]; ok {
		if !bytes.Equal(old, data) {
			return api.ErrConflict
		}
		return nil
	}
	m.objects[key] = bytes.Clone(data)
	return nil
}

func (m *memory) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	if offset < 0 || offset > int64(len(b)) || length < 0 || length > int64(len(b))-offset {
		return nil, api.ErrInvalid
	}
	return bytes.Clone(b[offset : offset+length]), nil
}

func (m *memory) Register(ctx context.Context, owner api.Scope, session string, rec Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := scopedID{owner, session, rec.ID}
	if old, ok := m.refs[key]; ok && old != rec {
		return api.ErrConflict
	}
	if g, ok := GenerationFromContext(ctx); ok {
		if m.generated == nil {
			m.generated = make(map[scopedID]struct{ request, id string })
			m.mediaReceipts = make(map[scopedID]bool)
		}
		k := scopedID{owner, session, g.OperationHash}
		v := struct{ request, id string }{g.RequestHash, rec.ID}
		if prior, ok := m.generated[k]; ok && prior != v {
			return api.ErrConflict
		}
		m.generated[k] = v
		m.mediaReceipts[key] = true
	}
	m.refs[key] = rec
	return nil
}

func (m *memory) HasMediaReceipt(ctx context.Context, o api.Scope, sid, id string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.mediaReceipts[scopedID{o, sid, id}], ctx.Err()
}

func (m *memory) GenerationID(ctx context.Context, o api.Scope, sid string, g Generation) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.generated[scopedID{o, sid, g.OperationHash}]
	if !ok {
		return "", ErrNotFound
	}
	if v.request != g.RequestHash {
		return "", api.ErrConflict
	}
	return v.id, ctx.Err()
}

func (m *memory) Lookup(ctx context.Context, owner api.Scope, session, id string) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if rec, ok := m.refs[scopedID{owner, session, id}]; ok {
		return rec, nil
	}
	return Record{}, ErrNotFound
}
