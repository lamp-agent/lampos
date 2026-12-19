package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type memSwarmBudget struct {
	parent  string
	step    int
	payload json.RawMessage
	retry   map[string]time.Time
	settled map[string]bool
}

func (m *Memory) RecordSwarmBudget(ctx context.Context, claim contracts.Run, g string, p json.RawMessage) error {
	if !contracts.ValidBudget(g, p) {
		return api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if r.CheckpointStep != claim.CheckpointStep {
		return api.ErrConflict
	}
	if m.swarmBudgets == nil {
		m.swarmBudgets = make(map[string]*memSwarmBudget)
	}
	if old := m.swarmBudgets[g]; old != nil {
		if old.parent != r.ID || old.step != r.CheckpointStep || !bytes.Equal(old.payload, contracts.CanonicalJSON(p)) {
			return api.ErrConflict
		}
		return nil
	}
	m.swarmBudgets[g] = &memSwarmBudget{r.ID, r.CheckpointStep, contracts.CanonicalJSON(p), make(map[string]time.Time), make(map[string]bool)}
	return nil
}

func (m *Memory) PendingSwarmBudgets(ctx context.Context, limit int) ([]contracts.SwarmBudgetWork, error) {
	if limit < 1 || limit > 256 {
		return nil, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	var out []contracts.SwarmBudgetWork
	for group, b := range m.swarmBudgets {
		if !contracts.MayWorkFor(ctx, m.runs[b.parent].Owner) {
			continue
		}
		add := func(child string) {
			if len(out) < limit && !b.settled[child] && !b.retry[child].After(now) {
				out = append(out, contracts.SwarmBudgetWork{GroupID: group, ChildRunID: child, Payload: slices.Clone(b.payload)})
				b.retry[child] = now.Add(5 * time.Second)
			}
		}
		if g := m.swarmGroups[group]; g != nil {
			for _, v := range g.Members {
				if contracts.TerminalRun(m.runs[v.RunID].Status) {
					add(v.RunID)
				}
			}
		} else if r := m.runs[b.parent]; contracts.TerminalRun(r.Status) || r.CheckpointStep > b.step {
			add("")
		}
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func (m *Memory) AckSwarmBudget(ctx context.Context, group, child string) error {
	if !contracts.ValidID(group) || child != "" && !contracts.ValidID(child) {
		return api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.swarmBudgets[group]
	if b == nil {
		return nil
	}
	if !contracts.MayWorkFor(ctx, m.runs[b.parent].Owner) {
		return api.ErrForbidden
	}
	if _, ok := b.retry[child]; !ok {
		return nil
	}
	b.settled[child] = true
	if g := m.swarmGroups[group]; child == "" || g != nil && len(b.settled) == len(g.Members) {
		delete(m.swarmBudgets, group)
	}
	return nil
}
