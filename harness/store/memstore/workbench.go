package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"sort"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// ToolCardResult returns a committed tool receipt scoped to its owner, session
// and run. A provider that reuses a call ID cannot select an ambiguous receipt.
func (m *Memory) ToolCardResult(ctx context.Context, o api.Scope, sid, rid, cid string) (json.RawMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[sid]
	r, ok := m.runs[rid]
	if !ok || r.Owner != o || r.SessionID != sid || h == nil || h.session.Owner != o {
		return nil, contracts.ErrNotFound
	}
	var found json.RawMessage
	for _, e := range h.stream {
		if e.RunID != rid || e.Type != "tool.result" {
			continue
		}
		var ref struct {
			ID string `json:"call_id"`
		}
		if err := json.Unmarshal(e.Data, &ref); err != nil {
			return nil, err
		}
		if ref.ID == cid {
			if found != nil {
				return nil, api.ErrConflict
			}
			found = e.Data
		}
	}
	if found == nil {
		return nil, contracts.ErrNotFound
	}
	return bytes.Clone(found), nil
}

func (m *Memory) ListTaskJournal(ctx context.Context, o api.Scope, q contracts.TaskJournalQuery) ([]contracts.RunEvent, error) {
	if err := q.Valid(o); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[q.SessionID]
	r, ok := m.runs[q.RunID]
	if h == nil || h.session.Owner != o || (q.RunID != "" && (!ok || r.Owner != o || r.SessionID != q.SessionID)) {
		return nil, contracts.ErrNotFound
	}
	if q.After >= uint64(len(h.stream)) {
		return nil, nil
	}
	out := make([]contracts.RunEvent, 0, q.Limit)
	page := h.stream[q.After:]
	eventTypes := q.EventTypes()
	for i := range page {
		if i%256 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		j := i
		if q.History || q.Latest {
			j = len(page) - 1 - i
		}
		event := page[j]
		if (q.RunID != "" && event.RunID != q.RunID) || !slices.Contains(eventTypes, event.Type) {
			continue
		}
		event.Data = bytes.Clone(event.Data)
		out = append(out, event)
		if len(out) == q.Limit {
			break
		}
	}
	if q.History || q.Latest {
		slices.Reverse(out)
	}
	return out, nil
}

var _ contracts.WorkbenchHistoryStore = (*Memory)(nil)

func (m *Memory) WorkbenchTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]contracts.TaskWindow, error) {
	if err := contracts.ValidateTaskPage(owner, afterID, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	tasks := make([]contracts.TaskWindow, 0)
	for _, h := range m.sessions {
		s := h.session
		if s.Owner == owner && s.Kind == harness.Task && s.ID > afterID {
			tasks = append(tasks, contracts.TaskWindow{Session: s, Archived: h.archived})
		}
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].Session.ID < tasks[j].Session.ID })
	tasks = tasks[:min(limit, len(tasks))]
	pending := make(map[string]*contracts.TaskWindow, len(tasks))
	for i := range tasks {
		pending[tasks[i].Session.ID] = &tasks[i]
	}
	for i := len(m.runOrder) - 1; i >= 0 && len(pending) > 0; i-- {
		run := m.runs[m.runOrder[i]]
		if task := pending[run.SessionID]; task != nil && run.Owner == owner {
			waiting := run.Status == contracts.RunWaitingApproval || run.Status == contracts.RunWaitingUserInput
			if task.LatestRun == nil || waiting {
				run.Interaction = run.InteractionView()
				run.Checkpoint, run.Input, run.Overrides = nil, nil, nil
				if task.LatestRun == nil {
					task.LatestRun = &run
				}
				if waiting {
					task.PendingApprovalRun = &run
					delete(pending, run.SessionID)
				}
			}
		}
	}
	m.mu.RUnlock()
	rows := make([]*harness.Session, len(tasks))
	for i := range tasks {
		rows[i] = &tasks[i].Session
	}
	if err := m.loadSessionRevisions(ctx, owner, rows); err != nil {
		return nil, err
	}
	return tasks, nil
}

func (m *Memory) WorkbenchHistory(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, uint64, error) {
	page, err := m.WorkbenchHistoryPage(ctx, owner, id, after, limit)
	return page.Events, page.StreamHead, err
}

func (m *Memory) WorkbenchHistoryPage(ctx context.Context, owner api.Scope, id string, after uint64, limit int) (contracts.HistoryPage, error) {
	if err := owner.Validate(); err != nil {
		return contracts.HistoryPage{}, err
	}
	if err := contracts.ValidPage(limit); err != nil {
		return contracts.HistoryPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return contracts.HistoryPage{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != owner {
		return contracts.HistoryPage{}, contracts.ErrNotFound
	}
	return contracts.HistoryPage{Events: h.eventPage(after, limit), StreamHead: uint64(len(h.stream)), LineageRevision: h.session.LineageRevision}, nil
}
