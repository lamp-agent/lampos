package store

import (
	"context"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
)

type memorySteer struct {
	SteerItem
	images    []api.Attachment
	selection *canvas.Selection
	step      int
	seq       uint64
}

func (m *Memory) activeTurnLocked(h *history) (Run, bool) {
	for _, id := range m.runOrder {
		r := m.runs[id]
		if r.SessionID == h.session.ID && !terminalRun(r.Status) && (r.Kind != KindMemoryWeave || r.Status == RunRunning) && h.queueItems[id].Status != "PENDING" {
			return r, true
		}
	}
	return Run{}, false
}

func (m *Memory) admitTurnLocked(ctx context.Context, h *history, r Run, explicit bool) error {
	if m.currentTimelineLocked(h.session.ID) != "" {
		return api.ErrConflict
	}
	_, busy := m.activeTurnLocked(h)
	if (explicit || busy) && len(h.queue) >= maxPendingTurns {
		return api.ErrConflict
	}
	v := contentOf(r)
	if v.InboxApproval != nil {
		item, err := m.inboxLocked(ctx, r.Owner, v.InboxApproval.ItemID)
		if err != nil {
			return err
		}
		if err := checkInboxApproval(r, v, item); err != nil {
			return err
		}
		now := time.Now().UTC()
		if !now.Before(item.ExpiresAt) {
			return api.ErrConflict
		}
		item.Status, item.ApprovalRunID, item.DecidedAt = api.InboxApproved, r.ID, now
		m.putInboxLocked(r.Owner, item)
	}
	if !explicit && !busy {
		return nil
	}
	q := QueueItem{ID: r.ID, SessionID: r.SessionID, Text: v.Text, AttachmentCount: len(v.Images), Position: len(h.queue) + 1, Status: "DISPATCHED"}
	if busy {
		q.Status = "PENDING"
		h.queue = append(h.queue, r.ID)
	}
	if h.queueItems == nil {
		h.queueItems = make(map[string]QueueItem)
	}
	h.queueItems[r.ID] = q
	return nil
}

func (m *Memory) advanceTurnLocked(h *history) {
	if len(h.queue) == 0 {
		return
	}
	if _, ok := m.activeTurnLocked(h); ok {
		return
	}
	id := h.queue[0]
	m.takeQueueLocked(h, id, "DISPATCHED")
}

func (m *Memory) takeQueueLocked(h *history, id, status string) {
	q := h.queueItems[id]
	h.queue = slices.Delete(h.queue, q.Position-1, q.Position)
	q.Status = status
	h.queueItems[id] = q
	for i := q.Position - 1; i < len(h.queue); i++ {
		other := h.queueItems[h.queue[i]]
		other.Position = i + 1
		h.queueItems[other.ID] = other
	}
	m.streamLocked(m.runs[id], queueEvent(m.runs[id], id, status))
}

func (m *Memory) endTurnLocked(h *history, r Run) {
	for i := range h.steers {
		e := &h.steers[i]
		if e.RunID == r.ID && e.Status == "PENDING" {
			e.Status = "EXPIRED"
			m.streamLocked(r, steerEvent(e.SteerItem, 0))
		}
	}
	m.advanceTurnLocked(h)
}

func (m *Memory) ListQueue(ctx context.Context, o api.Scope, sid string) ([]QueueItem, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return nil, err
	}
	out := make([]QueueItem, 0, len(h.queue))
	for _, id := range h.queue {
		out = append(out, h.queueItems[id])
	}
	return out, nil
}

func (m *Memory) EditQueue(ctx context.Context, o api.Scope, sid, id string, patch QueuePatch) (QueueItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return QueueItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return QueueItem{}, err
	}
	q, ok := h.queueItems[id]
	if !ok {
		return QueueItem{}, ErrNotFound
	}
	if q.Status != "PENDING" {
		return QueueItem{}, api.ErrConflict
	}
	if err := validatePatch(q, len(h.queue), patch); err != nil {
		return QueueItem{}, err
	}
	if patch.unchanged(q) {
		return q, nil
	}
	if patch.Text != nil && *patch.Text != q.Text && (m.runs[id].OriginEventSeq > 0 || contentOf(m.runs[id]).InboxApproval != nil) {
		return q, api.ErrConflict
	}
	if patch.Text != nil {
		q.Text = *patch.Text
	}
	h.queueItems[id] = q
	if patch.Position != nil && q.Position != *patch.Position {
		h.queue = slices.Delete(h.queue, q.Position-1, q.Position)
		h.queue = slices.Insert(h.queue, *patch.Position-1, id)
		for i, key := range h.queue {
			item := h.queueItems[key]
			item.Position = i + 1
			h.queueItems[key] = item
		}
	}
	m.streamLocked(m.runs[id], queueEvent(m.runs[id], id, q.Status))
	return h.queueItems[id], nil
}

func (m *Memory) DeleteQueue(ctx context.Context, o api.Scope, sid, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return err
	}
	q, ok := h.queueItems[id]
	if !ok {
		return ErrNotFound
	}
	if q.Status == "DELETED" {
		return nil
	}
	if q.Status != "PENDING" {
		return api.ErrConflict
	}
	m.takeQueueLocked(h, id, "DELETED")
	m.cancelReservedLocked(m.runs[id])
	return nil
}

func (m *Memory) cancelReservedLocked(r Run) Run {
	r.LeaseEpoch++
	r.Status, r.LeaseOwner, r.LeaseExpiresAt, r.WakeAt = RunCanceled, "", time.Time{}, time.Time{}
	return m.storeStatusLocked(r)
}

func (m *Memory) CancelTurn(ctx context.Context, o api.Scope, id string, clearQueue bool) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return Run{}, ErrNotFound
	}
	if terminalRun(r.Status) {
		return copyRun(r), nil
	}
	h := m.sessions[r.SessionID]
	if clearQueue {
		for _, key := range h.queue {
			if !m.runs[key].AllowsInitiatingActor(ctx) {
				return Run{}, api.ErrForbidden
			}
		}
	}
	if q := h.queueItems[id]; q.Status == "PENDING" {
		m.takeQueueLocked(h, id, "DELETED")
	}
	if clearQueue {
		for len(h.queue) > 0 {
			key := h.queue[len(h.queue)-1]
			m.takeQueueLocked(h, key, "DELETED")
			m.cancelReservedLocked(m.runs[key])
		}
	}
	r = m.cancelReservedLocked(r)
	m.endTurnLocked(h, r)
	return r, nil
}

func (m *Memory) addSteerLocked(ctx context.Context, h *history, id, text string, images []api.Attachment, queued *Run) (SteerItem, error) {
	n := 0
	for _, s := range h.steers {
		if s.ID == id {
			if !m.runs[s.RunID].AllowsInitiatingActor(ctx) {
				return SteerItem{}, api.ErrForbidden
			}
			if s.Text != text {
				return SteerItem{}, api.ErrConflict
			}
			return s.SteerItem, nil
		}
		if s.Status == "PENDING" {
			n++
		}
	}
	if n >= maxPendingTurns {
		return SteerItem{}, api.ErrConflict
	}
	r, ok := m.activeTurnLocked(h)
	if !ok || !steerable(r) {
		return SteerItem{}, api.ErrConflict
	}
	if !r.AllowsInitiatingActor(ctx) {
		return SteerItem{}, api.ErrForbidden
	}
	if queued != nil && !canPromote(*queued, r) {
		return SteerItem{}, api.ErrConflict
	}
	s := SteerItem{ID: id, SessionID: r.SessionID, RunID: r.ID, Text: text, Status: "PENDING"}
	entry := memorySteer{SteerItem: s, images: slices.Clone(images)}
	if queued != nil {
		entry.selection = contentOf(*queued).CanvasSelection
	}
	h.steers = append(h.steers, entry)
	return s, nil
}

func (m *Memory) AddSteer(ctx context.Context, o api.Scope, sid, key, text string) (SteerItem, error) {
	if err := validateSteer(key, text); err != nil {
		return SteerItem{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return SteerItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return SteerItem{}, err
	}
	return m.addSteerLocked(ctx, h, steerID("steer", o, sid, key), text, nil, nil)
}

func (m *Memory) PromoteQueue(ctx context.Context, o api.Scope, sid, id string) (SteerItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return SteerItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return SteerItem{}, err
	}
	q, ok := h.queueItems[id]
	if !ok {
		return SteerItem{}, ErrNotFound
	}
	if q.Status != "PENDING" && q.Status != "PROMOTED" {
		return SteerItem{}, api.ErrConflict
	}
	r := m.runs[id]
	s, err := m.addSteerLocked(ctx, h, steerID("promote", o, sid, id), q.Text, contentOf(r).Images, &r)
	if err != nil || q.Status == "PROMOTED" {
		return s, err
	}
	m.takeQueueLocked(h, id, "PROMOTED")
	m.cancelReservedLocked(r)
	return s, nil
}

func (m *Memory) DrainSteers(ctx context.Context, claim Run) ([]AppliedSteer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return nil, err
	}
	if r.CheckpointStep != claim.CheckpointStep {
		return nil, ErrStaleLeaseFence
	}
	h := m.sessions[r.SessionID]
	var out []AppliedSteer
	var added []int
	beforeSession, beforeSegments, beforeTail := h.session, h.segments, h.tailStart
	rollback := func() {
		for i := len(added) - 1; i >= 0; i-- {
			s := &h.steers[added[i]]
			delete(m.byEvent, s.ID)
			h.events = h.events[:len(h.events)-1]
			s.Status = "PENDING"
			s.step, s.seq = 0, 0
		}
		h.session, h.segments, h.tailStart = beforeSession, beforeSegments, beforeTail
	}
	for i := range h.steers {
		s := &h.steers[i]
		if s.RunID != r.ID {
			continue
		}
		if s.Status == "APPLIED" && s.step == r.CheckpointStep {
			out = append(out, s.applied(clone(m.byEvent[s.ID])))
			continue
		}
		if s.Status != "PENDING" {
			continue
		}
		if _, exists := m.byEvent[s.ID]; exists {
			rollback()
			return nil, api.ErrConflict
		}
		e, err := m.appendEventLocked(steerCanonical(r, s.SteerItem, s.images), h.session.LastSeq)
		if err != nil {
			rollback()
			return nil, err
		}
		s.Status, s.step, s.seq = "APPLIED", r.CheckpointStep, e.Seq
		added = append(added, i)
		out = append(out, s.applied(e))
	}
	if err := ctx.Err(); err != nil {
		rollback()
		return nil, err
	}
	if !time.Now().Before(r.LeaseExpiresAt) {
		rollback()
		return nil, ErrStaleLeaseFence
	}
	for _, i := range added {
		s := h.steers[i]
		m.streamLocked(r, steerEvent(s.SteerItem, s.seq))
	}
	return out, nil
}

func (s memorySteer) applied(event harness.SessionEvent) AppliedSteer {
	result := AppliedSteer{SessionEvent: event}
	if s.selection != nil {
		selection := *s.selection
		result.CanvasSelection = &selection
	}
	return result
}
