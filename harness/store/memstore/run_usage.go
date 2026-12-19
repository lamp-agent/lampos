package memstore

import (
	"context"
	"math"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func addUsage(a, b api.RunUsage) (api.RunUsage, error) {
	if a.InputTokens > math.MaxInt64-b.InputTokens || a.CachedTokens > math.MaxInt64-b.CachedTokens ||
		a.OutputTokens > math.MaxInt64-b.OutputTokens || a.ToolCalls > math.MaxInt64-b.ToolCalls ||
		a.CostMicros > math.MaxInt64-b.CostMicros || a.VerifierCalls > math.MaxInt64-b.VerifierCalls ||
		a.UnpricedCalls > math.MaxInt64-b.UnpricedCalls {
		return a, api.ErrInvalid
	}
	a.InputTokens += b.InputTokens
	a.CachedTokens += b.CachedTokens
	a.OutputTokens += b.OutputTokens
	a.ToolCalls += b.ToolCalls
	a.CostMicros += b.CostMicros
	a.VerifierCalls += b.VerifierCalls
	a.UnpricedCalls += b.UnpricedCalls
	return a, nil
}

// Only admission can create an edge. The parent comes from the checked lease,
// never from a caller-supplied parent ID or from a session's previous turn.
func (m *Memory) addDescendantsLocked(parent string, count int64) {
	for parent != "" {
		r := m.runs[parent]
		r.SubtreeUsage.ChildRuns += count
		m.runs[parent] = r
		parent = r.ParentRunID
	}
}

func (m *Memory) RecordRunUsage(ctx context.Context, claim contracts.Run, operation string, u api.RunUsage) error {
	key, err := contracts.ReceiptKey(claim.ID, operation, u)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if got, ok := m.usageReceipts[key]; ok {
		if got != u {
			return api.ErrConflict
		}
		return nil
	}
	// Preflight the complete path before publishing any increments.
	pending := make([]contracts.Run, 0, 4)
	if r.SelfUsage, err = addUsage(r.SelfUsage, u); err != nil {
		return err
	}
	for {
		if r.SubtreeUsage, err = addUsage(r.SubtreeUsage, u); err != nil {
			return err
		}
		pending = append(pending, r)
		if r.ParentRunID == "" {
			break
		}
		r = m.runs[r.ParentRunID]
	}
	if m.usageReceipts == nil {
		m.usageReceipts = make(map[contracts.RunUsageKey]api.RunUsage)
	}
	m.usageReceipts[key] = u
	for _, entry := range pending {
		m.runs[entry.ID] = entry
	}
	return nil
}
