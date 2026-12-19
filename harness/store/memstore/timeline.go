package memstore

import (
	"context"
	"reflect"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) currentTimelineLocked(sessionID string) string {
	for _, op := range m.timelineOps {
		if !op.Terminal() && (op.SessionID == sessionID || op.ChildSessionID == sessionID) {
			return op.OperationID
		}
	}
	return ""
}

var _ rewind.TimelineStore = (*Memory)(nil)

func copyOperation(v rewind.Operation) rewind.Operation {
	if v.Checkpoint != nil {
		cp := copyWorkspaceCheckpoint(*v.Checkpoint)
		v.Checkpoint = &cp
	}
	if v.ExpectedRevision != nil {
		revision := *v.ExpectedRevision
		v.ExpectedRevision = &revision
	}
	if v.ExpectedHeadSeqNo != nil {
		head := *v.ExpectedHeadSeqNo
		v.ExpectedHeadSeqNo = &head
	}
	return v
}

func (m *Memory) TimelineOperation(ctx context.Context, o api.Scope, sid, id string) (rewind.Operation, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return rewind.Operation{}, err
	}
	if _, err := m.find(o, sid); err != nil {
		return rewind.Operation{}, err
	}
	row, ok := m.timelineOps[sid+"/"+id]
	if !ok {
		return rewind.Operation{}, contracts.ErrNotFound
	}
	return copyOperation(row), nil
}

func (m *Memory) BeginTimeline(ctx context.Context, o api.Scope, q rewind.Request) (rewind.Operation, error) {
	if err := q.Validate(); err != nil {
		return rewind.Operation{}, err
	}
	var result rewind.Operation
	_, err := m.editLineage(ctx, o, q.SessionID, func() (harness.Session, error) {
		h, err := m.find(o, q.SessionID)
		if err != nil {
			return harness.Session{}, err
		}
		s := h.session
		key := s.ID + "/" + q.OperationID
		if old, ok := m.timelineOps[key]; ok {
			if !reflect.DeepEqual(old.Request, q) {
				return s, api.ErrConflict
			}
			result = copyOperation(old)
			return s, nil
		}
		if !contracts.TimelineEligible(s) {
			return s, api.ErrForbidden
		}
		if m.currentTimelineLocked(s.ID) != "" {
			return s, api.ErrConflict
		}
		if q.ExpectedRevision != nil && *q.ExpectedRevision != s.LineageRevision || q.ExpectedHeadSeqNo != nil && *q.ExpectedHeadSeqNo != s.ActiveHead() {
			return s, api.ErrConflict
		}
		through := s.ActiveHead()
		if q.Kind == rewind.Rewind {
			through = s.LastSeq
		}
		if (q.CheckpointID == "" || q.Mode != rewind.WorkspaceOnly) && !h.includes(through, q.TargetSeqNo) {
			return s, api.ErrInvalid
		}
		if q.Kind == rewind.Fork && (m.sessions[q.ChildSessionID] != nil || m.currentTimelineLocked(q.ChildSessionID) != "") {
			return s, api.ErrConflict
		}
		now := time.Now().UTC()
		result = rewind.Operation{Request: q, Stage: rewind.Pending, CreatedAt: now, UpdatedAt: now}
		if q.WantsWorkspace() {
			cp, err := m.resolveCheckpointLocked(o, s.ID, q.TargetSeqNo, q.CheckpointID)
			if err != nil {
				return s, err
			}
			if q.Kind == rewind.Fork && cp.TargetKind != "CLOUD_COMPUTER" {
				return s, api.ErrForbidden
			}
			result.Checkpoint = &cp
		}
		for _, r := range m.runs {
			if r.SessionID == s.ID && !contracts.TerminalRun(r.Status) {
				return s, rewind.ErrActiveRuns
			}
		}
		if m.timelineOps == nil {
			m.timelineOps = make(map[string]rewind.Operation)
		}
		m.timelineOps[key] = copyOperation(result)
		state := m.mutationLocked(o)
		state.timelines++
		state.generation++
		return s, nil
	})
	return result, err
}

func (m *Memory) AdvanceTimeline(ctx context.Context, o api.Scope, sid, id, from, to, safety string) (rewind.Operation, error) {
	scoped := rewind.WithOperation(ctx, id)
	var result rewind.Operation
	_, err := m.editLineage(scoped, o, sid, func() (harness.Session, error) {
		h, err := m.find(o, sid)
		if err != nil {
			return harness.Session{}, err
		}
		s := h.session
		key := sid + "/" + id
		op, ok := m.timelineOps[key]
		if !ok {
			return s, contracts.ErrNotFound
		}
		if op.Stage == to && (safety == "" || safety == op.SafetyCheckpointID) {
			result = copyOperation(op)
			return s, nil
		}
		if !op.AllowsTransition(from, to) || safety != "" && to != rewind.SafetySaved && safety != op.SafetyCheckpointID {
			return s, api.ErrConflict
		}
		switch to {
		case rewind.Aborted:
			if op.Stage == rewind.Forked {
				child := m.sessions[op.ChildSessionID]
				if child == nil || child.session.Owner != o || child.session.ForkedFromSessionID != sid {
					return s, api.ErrConflict
				}
				child.archived = true
			}
		case rewind.Forked:
			_, err = m.forkSessionLocked(scoped, o, sid, op.ChildSessionID, op.TargetSeqNo)
		case rewind.SafetySaved:
			cp, ok := m.workspaceCheckpoints[safety]
			if !ok || safety != rewind.SafetyID(sid, id) || op.Checkpoint == nil || cp.SessionID != s.ID || cp.SeqNo != s.ActiveHead() || cp.Kind != "PRE_REWIND_SAFETY" || cp.TargetKind != op.Checkpoint.TargetKind || cp.TargetID != op.Checkpoint.TargetID {
				return s, api.ErrConflict
			}
			op.SafetyCheckpointID = safety
		case rewind.Completed:
			if op.ForkWorkspace {
				cp, ok := m.workspaceCheckpoints[rewind.SafetyID(op.ChildSessionID, id)]
				if !ok || cp.SessionID != op.ChildSessionID || cp.Kind != "STEP" || cp.SeqNo != op.TargetSeqNo || op.Checkpoint == nil || cp.TargetID != op.Checkpoint.TargetID {
					return s, api.ErrConflict
				}
			}
			if op.Kind == rewind.Rewind && op.Mode != rewind.WorkspaceOnly {
				_, err = m.rewindSessionLocked(scoped, o, sid, op.TargetSeqNo)
			}
		}
		if err != nil {
			return s, err
		}
		op.Stage = to
		op.UpdatedAt = time.Now().UTC()
		m.timelineOps[key] = op
		state := m.mutationLocked(o)
		if op.Terminal() {
			state.timelines--
		}
		state.generation++
		result = copyOperation(op)
		return s, nil
	})
	return result, err
}

// Return a bounded page of active run IDs. A long-lived run may have hundreds
// of completed successors and must not disappear behind recent-history limits.
func (m *Memory) ActiveTimelineRuns(ctx context.Context, o api.Scope, sid string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := m.find(o, sid); err != nil {
		return nil, err
	}
	ids := []string{}
	for id, r := range m.runs {
		if r.SessionID == sid && r.Owner == o && !contracts.TerminalRun(r.Status) {
			ids = append(ids, id)
			if len(ids) >= contracts.MaxPageSize {
				break
			}
		}
	}
	return ids, nil
}
