// Package store persists validated runtime manifests. The caller authenticates
// the actor and resolves one authorized scope before accessing this package.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

const (
	MaxPackages = 32
	// A delegated passport can carry at most 256 non-bundle grants. Reject
	// excessive packages before they can invalidate the next turn.
	MaxTools = 256
)

var (
	ErrConflict = errors.New("extension contribution conflict or package limit reached")
	ErrNotFound = errors.New("extension package not installed")
)

// Store replaces an entire package by ID. List always returns an independent,
// ID-sorted snapshot of exactly one tenant and its specified Agent or app.
type Store interface {
	Install(context.Context, extension.Scope, extension.Manifest) error
	Remove(context.Context, extension.Scope, string) error
	List(context.Context, extension.Scope) ([]extension.Manifest, error)
	// FindAgentPackages returns matching package IDs across authorized Agent scopes.
	FindAgentPackages(ctx context.Context, tenant string, agents, packages []string) ([]string, error)
	MCPHub
}

// MCP registrations belong to the personal owner. Agent-scoped extension
// manifests alone cannot express this scope, especially for shared agents.
type MCPRegistration struct {
	ServerID   string
	Endpoint   string
	AgentIDs   []string
	Generation string
}

type MCPHub interface {
	RegisterMCP(context.Context, api.Scope, MCPRegistration) error
	RemoveMCP(context.Context, api.Scope, string) error
	ListMCP(context.Context, api.Scope) ([]MCPRegistration, error)
}

type contribution struct{ slot, name, variant string }

func claims(m extension.Manifest) []contribution {
	keys := make([]contribution, 0, len(m.Tools)+len(m.Enrichers)+len(m.Triggers))
	for _, v := range m.Tools {
		keys = append(keys, contribution{"tool", v.Name, ""})
	}
	for _, v := range m.Enrichers {
		keys = append(keys, contribution{"enricher", v.Tag, v.CardType})
	}
	for _, v := range m.Triggers {
		keys = append(keys, contribution{"trigger", v.Source, ""})
	}
	return keys
}

func check(existing []extension.Manifest, next extension.Manifest) error {
	count := 0
	tools := len(next.Tools)
	occupied := make(map[contribution]bool)
	for _, m := range existing {
		if m.ID == next.ID {
			continue
		}
		count++
		tools += len(m.Tools)
		for _, key := range claims(m) {
			occupied[key] = true
		}
	}
	if count >= MaxPackages || tools > MaxTools {
		return ErrConflict
	}
	for _, key := range claims(next) {
		if occupied[key] {
			return ErrConflict
		}
		occupied[key] = true
	}
	return nil
}

func encode(ctx context.Context, s extension.Scope, m extension.Manifest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode extension: %w", err)
	}
	if len(b) > extension.MaxManifestBytes {
		return nil, errors.New("extension package exceeds encoded size limit")
	}
	return b, nil
}

func decode(id string, b []byte) (extension.Manifest, error) {
	var m extension.Manifest
	if err := json.Unmarshal(b, &m); err != nil || m.ID != id || m.Validate() != nil {
		return extension.Manifest{}, errors.New("invalid stored extension")
	}
	return m, nil
}

type memory struct {
	MemoryMCPHub
	mu       sync.RWMutex
	packages map[extension.Scope]map[string][]byte
}

func NewMemory() Store {
	return &memory{packages: make(map[extension.Scope]map[string][]byte)}
}

func (s *memory) Install(ctx context.Context, scope extension.Scope, m extension.Manifest) error {
	b, err := encode(ctx, scope, m)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, err := s.list(ctx, scope)
	if err != nil {
		return err
	}
	if err = check(current, m); err != nil {
		return err
	}
	if s.packages[scope] == nil {
		s.packages[scope] = make(map[string][]byte)
	}
	s.packages[scope][m.ID] = b
	return nil
}

func (s *memory) Remove(ctx context.Context, scope extension.Scope, id string) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.packages[scope][id]; !ok {
		return ErrNotFound
	}
	delete(s.packages[scope], id)
	if len(s.packages[scope]) == 0 {
		delete(s.packages, scope)
	}
	return nil
}

func (s *memory) List(ctx context.Context, scope extension.Scope) ([]extension.Manifest, error) {
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.list(ctx, scope)
}

func (s *memory) list(ctx context.Context, scope extension.Scope) ([]extension.Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]extension.Manifest, 0, len(s.packages[scope]))
	for id, b := range s.packages[scope] {
		m, err := decode(id, b)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b extension.Manifest) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}
