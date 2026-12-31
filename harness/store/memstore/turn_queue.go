package memstore

import (
	"context"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type memorySteer struct {
	contracts.SteerItem
	images    []api.Attachment
	selection *canvas.Selection
	step      int
	seq       uint64
}

func (m *Memory) activeTurnLocked(h *history) (contracts.Run, bool) {
	for _, id := range m.runOrder {
		r := m.runs[id]
		if r.SessionID == h.session.ID && !contracts.TerminalRun(r.Status) && (r.Kind != contracts.KindMemoryWeave || r.Status == contracts.RunRunning) && h.queueItems[id].Status != "PENDING" {
			return r, true
		}
	}
	return contracts.Run{}, false
}

func (m *Memory) admitTurnLocked(ctx context.Context, h *history, r contracts.Run, explicit bool) error {
	if m.currentTimelineLocked(h.session.ID) != "" {
		return api.ErrConflict
	}
	_, busy := m.activeTurnLocked(h)
	if (explicit || busy) && len(h.queue) >= contracts.MaxPendingTurns {
		return api.ErrConflict
	}
	v := contracts.ContentOf(r)
	if handoff := v.CallHandoff; handoff != nil {
		source, err := m.find(r.Owner, handoff.SourceSessionID)
		if err != nil {
			return err
		}
		target := h.session
		target.AgentVersion = r.AgentVersion
		if err := contracts.CheckCallAdmission(r, v, source.session, target, source.eventPage(handoff.SourceSeq-1, 1)); err != nil {
			return err
		}
	}
	if v.InboxApproval != nil {
		item, err := m.inboxLocked(ctx, r.Owner, v.InboxApproval.ItemID)
		if err != nil {
			return err
		}
		if err := contracts.CheckInboxApproval(r, v, item); err != nil {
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
	q := contracts.QueueItem{ID: r.ID, SessionID: r.SessionID, Text: v.Text, AttachmentCount: len(v.Images), Position: len(h.queue) + 1, Status: "DISPATCHED"}
	if busy {
		q.Status = "PENDING"
		h.queue = append(h.queue, r.ID)
	}
	if h.queueItems == nil {
		h.queueItems = make(map[string]contracts.QueueItem)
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
	m.streamLocked(m.runs[id], contracts.QueueEvent(m.runs[id], id, status))
}

func (m *Memory) endTurnLocked(h *history, r contracts.Run) {
	for i := range h.steers {
		e := &h.steers[i]
		if e.RunID == r.ID && e.Status == "PENDING" {
			e.Status = "EXPIRED"
			m.streamLocked(r, contracts.SteerEvent(e.SteerItem, 0))
		}
	}
	m.advanceTurnLocked(h)
}

func (m *Memory) ListQueue(ctx context.Context, o api.Scope, sid string) ([]contracts.QueueItem, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return nil, err
	}
	out := make([]contracts.QueueItem, 0, len(h.queue))
	for _, id := range h.queue {
		out = append(out, h.queueItems[id])
	}
	return out, nil
}

func (m *Memory) EditQueue(ctx context.Context, o api.Scope, sid, id string, patch contracts.QueuePatch) (contracts.QueueItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.QueueItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return contracts.QueueItem{}, err
	}
	q, ok := h.queueItems[id]
	if !ok {
		return contracts.QueueItem{}, contracts.ErrNotFound
	}
	if q.Status != "PENDING" {
		return contracts.QueueItem{}, api.ErrConflict
	}
	if err := contracts.ValidatePatch(q, len(h.queue), patch); err != nil {
		return contracts.QueueItem{}, err
	}
	if patch.Unchanged(q) {
		return q, nil
	}
	if patch.Text != nil && *patch.Text != q.Text {
		in := contracts.ContentOf(m.runs[id])
		if m.runs[id].OriginEventSeq > 0 || in.InboxApproval != nil || in.CallHandoff != nil {
			return q, api.ErrConflict
		}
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
	m.streamLocked(m.runs[id], contracts.QueueEvent(m.runs[id], id, q.Status))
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
		return contracts.ErrNotFound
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

func (m *Memory) cancelReservedLocked(r contracts.Run) contracts.Run {
	r.LeaseEpoch++
	r.Status, r.LeaseOwner, r.LeaseExpiresAt, r.WakeAt = contracts.RunCanceled, "", time.Time{}, time.Time{}
	return m.storeStatusLocked(r)
}

func (m *Memory) CancelTurn(ctx context.Context, o api.Scope, id string, clearQueue bool) (contracts.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return contracts.Run{}, contracts.ErrNotFound
	}
	if contracts.TerminalRun(r.Status) {
		return copyRun(r), nil
	}
	h := m.sessions[r.SessionID]
	if clearQueue {
		for _, key := range h.queue {
			if !m.runs[key].AllowsInitiatingActor(ctx) {
				return contracts.Run{}, api.ErrForbidden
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

func (m *Memory) addSteerLocked(ctx context.Context, h *history, id, text string, images []api.Attachment, queued *contracts.Run) (contracts.SteerItem, error) {
	n := 0
	for _, s := range h.steers {
		if s.ID == id {
			if !m.runs[s.RunID].AllowsInitiatingActor(ctx) {
				return contracts.SteerItem{}, api.ErrForbidden
			}
			if s.Text != text {
				return contracts.SteerItem{}, api.ErrConflict
			}
			return s.SteerItem, nil
		}
		if s.Status == "PENDING" {
			n++
		}
	}
	if n >= contracts.MaxPendingTurns {
		return contracts.SteerItem{}, api.ErrConflict
	}
	r, ok := m.activeTurnLocked(h)
	if !ok || !contracts.Steerable(r) {
		return contracts.SteerItem{}, api.ErrConflict
	}
	if !r.AllowsInitiatingActor(ctx) {
		return contracts.SteerItem{}, api.ErrForbidden
	}
	if queued != nil && !contracts.CanPromote(*queued, r) {
		return contracts.SteerItem{}, api.ErrConflict
	}
	s := contracts.SteerItem{ID: id, SessionID: r.SessionID, RunID: r.ID, Text: text, Status: "PENDING"}
	entry := memorySteer{SteerItem: s, images: slices.Clone(images)}
	if queued != nil {
		entry.selection = contracts.ContentOf(*queued).CanvasSelection
	}
	h.steers = append(h.steers, entry)
	return s, nil
}

func (m *Memory) AddSteer(ctx context.Context, o api.Scope, sid, key, text string) (contracts.SteerItem, error) {
	if err := contracts.ValidateSteer(key, text); err != nil {
		return contracts.SteerItem{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.SteerItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return contracts.SteerItem{}, err
	}
	return m.addSteerLocked(ctx, h, contracts.SteerID("steer", o, sid, key), text, nil, nil)
}

func (m *Memory) PromoteQueue(ctx context.Context, o api.Scope, sid, id string) (contracts.SteerItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.SteerItem{}, err
	}
	h, err := m.find(o, sid)
	if err != nil {
		return contracts.SteerItem{}, err
	}
	q, ok := h.queueItems[id]
	if !ok {
		return contracts.SteerItem{}, contracts.ErrNotFound
	}
	if q.Status != "PENDING" && q.Status != "PROMOTED" {
		return contracts.SteerItem{}, api.ErrConflict
	}
	r := m.runs[id]
	s, err := m.addSteerLocked(ctx, h, contracts.SteerID("promote", o, sid, id), q.Text, contracts.ContentOf(r).Images, &r)
	if err != nil || q.Status == "PROMOTED" {
		return s, err
	}
	m.takeQueueLocked(h, id, "PROMOTED")
	m.cancelReservedLocked(r)
	return s, nil
}

func (m *Memory) DrainSteers(ctx context.Context, claim contracts.Run) ([]contracts.AppliedSteer, error) {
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
		return nil, contracts.ErrStaleLeaseFence
	}
	h := m.sessions[r.SessionID]
	var out []contracts.AppliedSteer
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
			out = append(out, s.applied(contracts.CloneEvent(m.byEvent[s.ID])))
			continue
		}
		if s.Status != "PENDING" {
			continue
		}
		if _, exists := m.byEvent[s.ID]; exists {
			rollback()
			return nil, api.ErrConflict
		}
		e, err := m.appendEventLocked(contracts.SteerCanonical(r, s.SteerItem, s.images), h.session.LastSeq)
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
		return nil, contracts.ErrStaleLeaseFence
	}
	for _, i := range added {
		s := h.steers[i]
		m.streamLocked(r, contracts.SteerEvent(s.SteerItem, s.seq))
	}
	return out, nil
}

func (s memorySteer) applied(event harness.SessionEvent) contracts.AppliedSteer {
	result := contracts.AppliedSteer{SessionEvent: event}
	if s.selection != nil {
		selection := *s.selection
		result.CanvasSelection = &selection
	}
	return result
}
