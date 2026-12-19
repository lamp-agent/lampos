package memstore

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Each frozen interval refers directly to immutable physical events. Source
// heads may move, but neither a fork nor a rewind changes this interval.
type historySegment struct {
	frozenAt    time.Time
	source      *history
	first, last uint64
}

func (h *history) visitSegments(through uint64, visit func(historySegment) bool) {
	through = min(through, h.session.LastSeq)
	for _, seg := range h.segments {
		if seg.first > through {
			return
		}
		seg.last = min(seg.last, through)
		if !visit(seg) {
			return
		}
	}
	first := max(uint64(1), h.tailStart)
	if first <= through {
		visit(historySegment{source: h, first: first, last: through})
	}
}

func (h *history) freezeThrough(through uint64) []historySegment {
	var segments []historySegment
	now := time.Now().UTC()
	h.visitSegments(through, func(seg historySegment) bool {
		if seg.frozenAt.IsZero() {
			seg.frozenAt = now
		}
		segments = append(segments, seg)
		return true
	})
	return segments
}

func (h *history) visibleEvents(after, through uint64, visit func(harness.SessionEvent) bool) {
	h.visitSegments(through, func(seg historySegment) bool {
		if after >= seg.last {
			return true
		}
		rows := seg.source.events
		first, _ := slices.BinarySearchFunc(rows, max(seg.first, after+1), func(e harness.SessionEvent, n uint64) int { return cmp.Compare(e.Seq, n) })
		for _, e := range rows[first:] {
			if e.Seq > seg.last {
				break
			}
			if e.SessionID != h.session.ID {
				e.SourceSessionID = e.SessionID
				e.SessionID = h.session.ID
			}
			if !visit(e) {
				return false
			}
		}
		return true
	})
}

func (h *history) eventPage(after uint64, limit int) []harness.SessionEvent {
	out := make([]harness.SessionEvent, 0, min(limit, 32))
	h.visibleEvents(after, h.session.ActiveHead(), func(e harness.SessionEvent) bool { out = append(out, contracts.CloneEvent(e)); return len(out) < limit })
	return out
}

// Selecting an older boundary also selects its last visible summary. A later
// summary may cover that boundary but includes text from another future.
func (h *history) selectSummary() {
	h.coverage = 0
	h.session.LatestSummaryEventID = ""
	h.visitSegments(h.session.ActiveHead(), func(seg historySegment) bool {
		indices := seg.source.summaryIndexes
		rows := seg.source.events
		i, exact := slices.BinarySearchFunc(indices, seg.last, func(idx int, seq uint64) int { return cmp.Compare(rows[idx].Seq, seq) })
		if !exact {
			i--
		}
		if i >= 0 {
			e := rows[indices[i]]
			if e.Seq >= seg.first {
				h.session.LatestSummaryEventID = e.ID
				h.coverage = e.CoveredThrough
			}
		}
		return true
	})
}

func (h *history) includes(through, seq uint64) bool {
	if seq == 0 {
		return true
	}
	exists := false
	h.visibleEvents(seq-1, through, func(e harness.SessionEvent) bool { exists = e.Seq == seq; return false })
	return exists
}

// The registry lock is acquired before m.mu on edits that authorize an Agent.
func (m *Memory) editLineage(ctx context.Context, o api.Scope, id string, edit func() (harness.Session, error)) (harness.Session, error) {
	source, err := m.Get(ctx, o, id)
	if err != nil {
		return harness.Session{}, err
	}
	var result harness.Session
	err = m.AgentRegistry().WithInstalledAgents(ctx, o, []string{source.AgentReference()}, func(grants map[string]registry.Snapshot) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		row, err := edit()
		if err == nil {
			result = row
			result.AgentVersion = grants[row.AgentReference()].Version.Version
		}
		return err
	})
	return result, err
}

func (m *Memory) lineageSourceLocked(ctx context.Context, o api.Scope, id string) (*history, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := m.find(o, id)
	if err != nil {
		return nil, err
	}
	if op := m.currentTimelineLocked(id); op != "" && op != rewind.OperationID(ctx) {
		return nil, api.ErrConflict
	}
	if !contracts.TimelineEligible(h.session) {
		return nil, api.ErrForbidden
	}
	for _, r := range m.runs {
		if r.SessionID == id && !contracts.TerminalRun(r.Status) {
			return nil, api.ErrConflict
		}
	}
	return h, nil
}

func copySession(s harness.Session) harness.Session {
	if s.ActiveHeadSeqNo != nil {
		head := *s.ActiveHeadSeqNo
		s.ActiveHeadSeqNo = &head
	}
	return s
}

func (m *Memory) ForkSession(ctx context.Context, o api.Scope, source, child string, point uint64) (harness.Session, error) {
	return m.editLineage(ctx, o, source, func() (harness.Session, error) { return m.forkSessionLocked(ctx, o, source, child, point) })
}

func (m *Memory) forkSessionLocked(ctx context.Context, o api.Scope, source, child string, point uint64) (harness.Session, error) {
	if !contracts.ValidID(child) || source == child {
		return harness.Session{}, api.ErrInvalid
	}
	h, err := m.lineageSourceLocked(ctx, o, source)
	if err != nil {
		return harness.Session{}, err
	}
	if op := m.currentTimelineLocked(child); op != "" {
		intent, ok := m.timelineOps[source+"/"+op]
		if !ok || op != rewind.OperationID(ctx) || intent.Terminal() || intent.ChildSessionID != child {
			return harness.Session{}, api.ErrConflict
		}
	}
	if old := m.sessions[child]; old != nil {
		if !old.archived && old.session.Owner == o && old.session.ForkedFromSessionID == source && old.session.ForkPointSeqNo == point {
			return copySession(old.session), nil
		}
		return harness.Session{}, api.ErrConflict
	}
	if !h.includes(h.session.ActiveHead(), point) {
		return harness.Session{}, api.ErrInvalid
	}
	s := h.session
	s.ForkProfileKind = h.session.ProfileKind()
	s.Kind, s.ID, s.ForkedFromSessionID, s.ForkPointSeqNo = harness.Task, child, source, point
	s.ActiveHeadSeqNo, s.LastSeq, s.LineageRevision = nil, point, 1
	branch := newHistory(s)
	branch.forkCheckpointNo = m.lastCheckpointNo
	branch.segments = h.freezeThrough(point)
	branch.tailStart = point + 1
	branch.selectSummary()
	m.sessions[child] = branch
	return copySession(branch.session), nil
}

func (m *Memory) RewindSession(ctx context.Context, o api.Scope, id string, target uint64) (harness.Session, error) {
	return m.editLineage(ctx, o, id, func() (harness.Session, error) { return m.rewindSessionLocked(ctx, o, id, target) })
}

func (m *Memory) rewindSessionLocked(ctx context.Context, o api.Scope, id string, target uint64) (harness.Session, error) {
	h, err := m.lineageSourceLocked(ctx, o, id)
	if err != nil {
		return harness.Session{}, err
	}
	if !h.includes(h.session.LastSeq, target) {
		return harness.Session{}, api.ErrInvalid
	}
	if h.session.ActiveHead() != target {
		h.session.ActiveHeadSeqNo = nil
		if target != h.session.LastSeq {
			h.session.ActiveHeadSeqNo = &target
		}
		h.session.LineageRevision++
		h.selectSummary()
		m.bumpMutationLocked(o)
	}
	return copySession(h.session), nil
}

func (m *Memory) CheckTimelinePoint(ctx context.Context, o api.Scope, id string, seq uint64, redo bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.Validate() != nil || !contracts.ValidID(id) {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(o, id)
	if err != nil {
		return err
	}
	if !contracts.TimelineEligible(h.session) {
		return api.ErrForbidden
	}
	through := h.session.ActiveHead()
	if redo {
		through = h.session.LastSeq
	}
	if !h.includes(through, seq) {
		return api.ErrInvalid
	}
	return nil
}
