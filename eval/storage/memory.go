package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

type memoryRecord struct {
	owner           api.Scope
	summary, report []byte
}

type Memory struct {
	mu      sync.RWMutex
	records map[string]memoryRecord
}

func NewMemory() *Memory { return &Memory{records: make(map[string]memoryRecord)} }

func (m *Memory) Save(ctx context.Context, owner api.Scope, r eval.RunResult) error {
	if err := validateOwner(owner); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := encodeRun(r)
	if err != nil {
		return err
	}
	summary, err := json.Marshal(summarize(r))
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if old, ok := m.records[r.ID]; ok {
		if old.owner != owner {
			return ErrNotFound
		}
		if !bytes.Equal(old.report, data) {
			return api.ErrConflict
		}
		return nil
	}
	if m.records == nil {
		m.records = make(map[string]memoryRecord)
	}
	m.records[r.ID] = memoryRecord{owner, summary, data}
	return nil
}

func (m *Memory) Get(ctx context.Context, owner api.Scope, id string) (eval.RunResult, error) {
	var out eval.RunResult
	if err := validateOwner(owner); err != nil {
		return out, err
	}
	if err := validateID(id); err != nil {
		return out, err
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	m.mu.RLock()
	r, ok := m.records[id]
	m.mu.RUnlock()
	if !ok || r.owner != owner {
		return out, ErrNotFound
	}
	err := json.Unmarshal(r.report, &out)
	return out, err
}

func (m *Memory) List(ctx context.Context, owner api.Scope, before string, limit int) ([]Summary, error) {
	if err := validateList(owner, before, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	raw := make([][]byte, 0)
	for _, r := range m.records {
		if r.owner == owner {
			raw = append(raw, r.summary)
		}
	}
	m.mu.RUnlock()
	out := make([]Summary, 0, len(raw))
	for _, b := range raw {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var s Summary
		if err := json.Unmarshal(b, &s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return page(out, before, limit)
}

var _ Repository = (*Memory)(nil)
