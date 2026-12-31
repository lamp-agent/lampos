package memstore

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

var _ contracts.ProactiveInboxStore = (*Memory)(nil)

func copyInboxItem(i api.ProactiveInboxItem) api.ProactiveInboxItem {
	i.DraftPayload = bytes.Clone(i.DraftPayload)
	i.SourceEvents = slices.Clone(i.SourceEvents)
	return i
}

func (m *Memory) putInboxLocked(owner api.Scope, i api.ProactiveInboxItem) {
	if m.inbox == nil {
		m.inbox = make(map[api.Scope]map[string]api.ProactiveInboxItem)
	}
	if m.inbox[owner] == nil {
		m.inbox[owner] = make(map[string]api.ProactiveInboxItem)
	}
	m.inbox[owner][i.ItemID] = i
}

func inboxAt(i api.ProactiveInboxItem, now time.Time) api.ProactiveInboxItem {
	if i.Status == api.InboxPendingApproval && !now.Before(i.ExpiresAt) {
		i.Status = api.InboxExpired
	}
	return i
}

func (m *Memory) ListInbox(ctx context.Context, owner api.Scope, status string, limit int) ([]api.ProactiveInboxItem, error) {
	limit, err := contracts.InboxPage(owner, status, limit)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items := make([]api.ProactiveInboxItem, 0, limit)
	now := time.Now()
	for _, item := range m.inbox[owner] {
		i := inboxAt(item, now)
		if status == "" || i.Status == status {
			items = append(items, i)
		}
	}
	slices.SortFunc(items, func(a, b api.ProactiveInboxItem) int {
		if d := b.CreatedAt.Compare(a.CreatedAt); d != 0 {
			return d
		}
		return strings.Compare(b.ItemID, a.ItemID)
	})
	out := make([]api.ProactiveInboxItem, min(limit, len(items)))
	for j := range out {
		out[j] = copyInboxItem(items[j])
	}
	return out, ctx.Err()
}

func (m *Memory) InboxMetrics(ctx context.Context, owner api.Scope) (api.InboxMetrics, error) {
	var metrics api.InboxMetrics
	if err := contracts.CheckMetricsOwner(owner); err != nil {
		return metrics, err
	}
	// Capture just the active personal items under the store lock. Consult
	// current installations after releasing it, preserving registry lock order.
	groups := make(map[string]map[contracts.InboxGroup]int64)
	m.mu.RLock()
	now := time.Now().UTC()
	start := now.Add(-contracts.InboxMetricsWindow)
	for _, item := range m.inbox[owner] {
		if item.CreatedAt.Before(start) || item.CreatedAt.After(now) {
			continue
		}
		h := m.sessions[item.SessionID]
		if h == nil || h.archived || h.session.Owner != owner || h.session.AppID != "" || h.session.AgentID != item.AgentID || api.IsSystemAgentID(item.AgentID) {
			continue
		}
		if groups[item.AgentID] == nil {
			groups[item.AgentID] = make(map[contracts.InboxGroup]int64)
		}
		i := inboxAt(item, now)
		groups[item.AgentID][contracts.InboxGroup{Action: i.ActionKind, Status: i.Status, Execution: i.ExecutionStatus}]++
	}
	m.mu.RUnlock()
	bindings, err := m.AgentRegistry().Bindings(ctx, owner)
	if err != nil {
		return metrics, err
	}
	for _, b := range bindings {
		for group, count := range groups[b.AgentID] {
			if err := group.Count(&metrics, count); err != nil {
				return api.InboxMetrics{}, err
			}
		}
	}
	return contracts.FinishInboxMetrics(metrics, now), ctx.Err()
}

func (m *Memory) inboxLocked(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := owner.Validate(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	if err := ctx.Err(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	i, ok := m.inbox[owner][id]
	if !ok {
		return api.ProactiveInboxItem{}, contracts.ErrNotFound
	}
	return inboxAt(i, time.Now()), nil
}

func (m *Memory) GetInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	i, err := m.inboxLocked(ctx, owner, id)
	return copyInboxItem(i), err
}

func (m *Memory) DismissInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := defcon.CheckWrite(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	i, err := m.inboxLocked(ctx, owner, id)
	if err != nil {
		return i, err
	}
	now := time.Now().UTC()
	if (i.Status != api.InboxPendingApproval || !now.Before(i.ExpiresAt)) && i.Status != api.InboxInfoOnly {
		return api.ProactiveInboxItem{}, api.ErrConflict
	}
	i.Status, i.DecidedAt = api.InboxDismissed, now
	m.putInboxLocked(owner, i)
	return copyInboxItem(i), nil
}
