package memstore

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type drillToolKey struct{ run, operation string }

type drillHistory struct {
	calls map[drillToolKey]traffic.ToolReceipt
	bytes int
}

func (m *Memory) LookupDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *contracts.Run) (json.RawMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.drillToolSessionLocked(ctx, r, claim)
	if err != nil {
		return nil, err
	}
	return h.drill.lookup(r)
}

func (m *Memory) drillToolSessionLocked(ctx context.Context, r traffic.ToolReceipt, claim *contracts.Run) (*history, error) {
	if err := contracts.ValidateDrillTool(ctx, r, claim); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[r.SessionID]
	if h == nil || h.session.Owner != (api.Scope{TenantID: r.TenantID, UserID: r.UserID}) {
		return nil, api.ErrForbidden
	}
	if claim != nil {
		if _, err := m.leaseLocked(ctx, *claim); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (d *drillHistory) lookup(r traffic.ToolReceipt) (json.RawMessage, error) {
	if d == nil {
		return nil, nil
	}
	prior, ok := d.calls[drillToolKey{r.RunID, r.OperationID}]
	if !ok {
		return nil, nil
	}
	if prior.ToolName != r.ToolName || !contracts.SameToolArguments(prior.Arguments, r.Arguments) {
		return nil, api.ErrConflict
	}
	return slices.Clone(prior.Result), nil
}

func (m *Memory) RecordDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *contracts.Run) (json.RawMessage, error) {
	if !json.Valid(r.Result) {
		return nil, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h, err := m.drillToolSessionLocked(ctx, r, claim)
	if err != nil {
		return nil, err
	}
	if prior, err := h.drill.lookup(r); prior != nil || err != nil {
		return prior, err
	}
	if h.drill == nil {
		h.drill = &drillHistory{calls: make(map[drillToolKey]traffic.ToolReceipt)}
	}
	size := len(r.Arguments) + len(r.Result)
	if len(h.drill.calls) >= 1024 || size+h.drill.bytes > 8<<20 {
		return nil, api.ErrQuotaExceeded
	}
	r.RecordedAt = time.Now().UTC()
	r.Arguments = slices.Clone(r.Arguments)
	r.Result = slices.Clone(r.Result)
	h.drill.calls[drillToolKey{r.RunID, r.OperationID}] = r
	h.drill.bytes += size
	return slices.Clone(r.Result), nil
}

func (m *Memory) DrillToolCalls(ctx context.Context, owner api.Scope, sid string) ([]traffic.ToolReceipt, error) {
	c, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
	if err != nil || c.Class != traffic.DrillShadow {
		return nil, api.ErrForbidden
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[sid]
	if h == nil || h.session.Owner != owner {
		return nil, api.ErrForbidden
	}
	var out []traffic.ToolReceipt
	if h.drill != nil {
		for _, r := range h.drill.calls {
			r.Arguments = slices.Clone(r.Arguments)
			r.Result = slices.Clone(r.Result)
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b traffic.ToolReceipt) int { return a.RecordedAt.Compare(b.RecordedAt) })
	return out, nil
}
