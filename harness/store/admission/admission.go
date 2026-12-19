// Package admission serializes session writers in memory or through PostgreSQL.
package admission

import (
	"context"
	"fmt"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

var (
	_ contracts.SessionWriteAdmission = (*MemoryAdmission)(nil)
	_ contracts.SessionWriteAdmission = (*PostgresAdmission)(nil)
	_ contracts.SessionWriteAdmission = (*PostgresFenceAdmission)(nil)
)

type writeKey struct {
	owner   api.Scope
	session string
}

func validateWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if id == "" || fn == nil {
		return fmt.Errorf("%w: missing session or write callback", api.ErrInvalid)
	}
	return ctx.Err()
}

// MemoryAdmission serializes a complete logical write, including tool execution,
// without holding a repository mutex during I/O.
type MemoryAdmission struct {
	mu   sync.Mutex
	keys map[writeKey]*writeGate
}

type writeGate struct {
	occupied chan struct{}
	users    int // active or waiting
}

func NewMemoryAdmission() *MemoryAdmission {
	return &MemoryAdmission{keys: make(map[writeKey]*writeGate)}
}

func (m *MemoryAdmission) WithSessionWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) error {
	if err := validateWrite(ctx, owner, id, fn); err != nil {
		return err
	}
	key := writeKey{owner, id}
	m.mu.Lock()
	gate := m.keys[key]
	if gate == nil {
		gate = &writeGate{occupied: make(chan struct{}, 1)}
		m.keys[key] = gate
	}
	gate.users++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		gate.users--
		if gate.users == 0 {
			delete(m.keys, key)
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case gate.occupied <- struct{}{}:
		defer func() { <-gate.occupied }()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(ctx)
}
