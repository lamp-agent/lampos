package store

import (
	"cmp"
	"context"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
)

// A checkpoint with no new event is the baseline at the current visible head.
// A post-mutation checkpoint must accompany the actual tool receipt.
func validateRunWorkspaceCheckpoint(r Run, step RunStep, head uint64) error {
	cp := step.WorkspaceCheckpoint
	if cp == nil || cp.Kind != "STEP" || cp.SessionID != r.SessionID || cp.RunID != r.ID || cp.StepNo < 1 || cp.SeqNo != head ||
		step.Status != RunRunning || r.Kind == KindMemoryWeave || len(step.Events) > 1 ||
		len(step.Events) == 1 && step.Events[0].Role != api.Tool {
		return api.ErrInvalid
	}
	return nil
}

func (m *Memory) prepareWorkspaceCheckpointLocked(owner api.Scope, cp *rewind.Checkpoint) error {
	h := m.sessions[cp.SessionID]
	if h == nil || h.session.Owner != owner || h.archived {
		return ErrNotFound
	}
	if !h.includes(h.session.ActiveHead(), cp.SeqNo) {
		return api.ErrInvalid
	}
	if _, err := checkpointMetadata(cp); err != nil {
		return err
	}
	if cp.RunID != "" {
		r, exists := m.runs[cp.RunID]
		if !exists || r.Owner != owner || r.SessionID != cp.SessionID {
			return api.ErrForbidden
		}
	}
	if existing, ok := m.workspaceCheckpoints[cp.ID]; ok {
		cp.CreatedAt = existing.CreatedAt
		if !reflect.DeepEqual(existing, *cp) {
			return api.ErrConflict
		}
	} else {
		cp.CreatedAt = time.Now().UTC()
	}
	return nil
}

func (m *Memory) putWorkspaceCheckpointLocked(cp rewind.Checkpoint) {
	if m.workspaceCheckpoints == nil {
		m.workspaceCheckpoints = make(map[string]rewind.Checkpoint)
		m.checkpointNumbers = make(map[string]uint64)
	}
	if _, exists := m.workspaceCheckpoints[cp.ID]; !exists {
		m.lastCheckpointNo++
		m.checkpointNumbers[cp.ID] = m.lastCheckpointNo
	}
	m.workspaceCheckpoints[cp.ID] = copyWorkspaceCheckpoint(cp)
}

func copyWorkspaceCheckpoint(cp rewind.Checkpoint) rewind.Checkpoint {
	cp.AddedPaths = slices.Clone(cp.AddedPaths)
	cp.ModifiedPaths = slices.Clone(cp.ModifiedPaths)
	cp.DeletedPaths = slices.Clone(cp.DeletedPaths)
	cp.Warnings = slices.Clone(cp.Warnings)
	return cp
}

func (m *Memory) SaveCheckpoint(ctx context.Context, owner api.Scope, cp rewind.Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if cp.RunID != "" {
		return api.ErrForbidden
	}
	for _, op := range m.timelineOps {
		if op.Terminal() || op.SessionID != cp.SessionID && op.ChildSessionID != cp.SessionID {
			continue
		}
		h := m.sessions[cp.SessionID]
		safety := op.Kind == rewind.Rewind && op.SessionID == cp.SessionID && cp.Kind == "PRE_REWIND_SAFETY"
		clone := op.Kind == rewind.Fork && op.Stage == rewind.Forked && op.ChildSessionID == cp.SessionID && cp.Kind == "STEP"
		if h == nil || op.OperationID != rewind.OperationID(ctx) || cp.ID != rewind.SafetyID(cp.SessionID, op.OperationID) || cp.SeqNo != h.session.ActiveHead() || !safety && !clone {
			return api.ErrConflict
		}
	}
	if err := m.prepareWorkspaceCheckpointLocked(owner, &cp); err != nil {
		return err
	}
	m.putWorkspaceCheckpointLocked(cp)
	return nil
}

func (m *Memory) checkpointVisible(h *history, through uint64, cp rewind.Checkpoint) bool {
	if cp.Kind != "STEP" && cp.SessionID != h.session.ID || cp.SeqNo > through || !h.includes(through, cp.SeqNo) {
		return false
	}
	// A branch can capture its own workspace against an inherited event
	// (even seq zero). Follow metadata ancestry independently of event origin.
	owner := h.session.Owner
	for h != nil && h.session.Owner == owner {
		if h.session.ID == cp.SessionID {
			return true
		}
		if h.session.ForkedFromSessionID == "" || cp.SeqNo > h.session.ForkPointSeqNo || m.checkpointNumbers[cp.ID] > h.forkCheckpointNo {
			return false
		}
		h = m.sessions[h.session.ForkedFromSessionID]
	}
	return false
}

// Nearest visible boundary first, then most recently captured receipt.
func (m *Memory) checkpointOrder(a, b rewind.Checkpoint) int {
	if n := cmp.Compare(b.SeqNo, a.SeqNo); n != 0 {
		return n
	}
	if n := cmp.Compare(m.checkpointNumbers[b.ID], m.checkpointNumbers[a.ID]); n != 0 {
		return n
	}
	return strings.Compare(b.ID, a.ID)
}

func (m *Memory) Checkpoints(ctx context.Context, o api.Scope, sid string, before uint64, limit int) ([]rewind.Checkpoint, error) {
	if err := validPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[sid]
	if h == nil || h.session.Owner != o || h.archived {
		return nil, ErrNotFound
	}
	out := make([]rewind.Checkpoint, 0)
	for _, cp := range m.workspaceCheckpoints {
		if (before == 0 || cp.SeqNo < before) && (cp.Kind == "PRE_REWIND_SAFETY" && cp.SessionID == sid || m.checkpointVisible(h, h.session.ActiveHead(), cp)) {
			out = append(out, copyWorkspaceCheckpoint(cp))
		}
	}
	slices.SortFunc(out, m.checkpointOrder)
	return out[:min(limit, len(out))], nil
}

func (m *Memory) ResolveCheckpoint(ctx context.Context, o api.Scope, sid string, seq uint64, id string) (rewind.Checkpoint, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return rewind.Checkpoint{}, err
	}
	return m.resolveCheckpointLocked(o, sid, seq, id)
}

func (m *Memory) resolveCheckpointLocked(o api.Scope, sid string, seq uint64, id string) (rewind.Checkpoint, error) {
	h := m.sessions[sid]
	if h == nil || h.session.Owner != o || h.archived {
		return rewind.Checkpoint{}, ErrNotFound
	}
	if cp, ok := m.workspaceCheckpoints[id]; id != "" && ok && cp.Kind == "PRE_REWIND_SAFETY" && cp.SessionID == sid && cp.SeqNo == seq {
		return copyWorkspaceCheckpoint(cp), nil
	}
	if !h.includes(h.session.ActiveHead(), seq) {
		return rewind.Checkpoint{}, ErrNotFound
	}
	var best rewind.Checkpoint
	for _, cp := range m.workspaceCheckpoints {
		if cp.SeqNo != seq || id != "" && cp.ID != id || id == "" && cp.Kind != "STEP" || !m.checkpointVisible(h, seq, cp) {
			continue
		}
		if best.ID == "" || m.checkpointOrder(cp, best) < 0 {
			best = cp
		}
	}
	if best.ID == "" {
		return best, ErrNotFound
	}
	return copyWorkspaceCheckpoint(best), nil
}

// WorkspaceCheckpoint also resolves an inherited file tree from the portion
// of each ancestor still visible at the requested conversation boundary.
func (m *Memory) WorkspaceCheckpoint(ctx context.Context, owner api.Scope, session string, seq uint64, kind, target string) (rewind.Checkpoint, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return rewind.Checkpoint{}, err
	}
	h := m.sessions[session]
	if h == nil || h.session.Owner != owner || h.archived {
		return rewind.Checkpoint{}, ErrNotFound
	}
	if !h.includes(h.session.ActiveHead(), seq) {
		return rewind.Checkpoint{}, ErrNotFound
	}
	var best rewind.Checkpoint
	for _, cp := range m.workspaceCheckpoints {
		if cp.Kind != "STEP" || cp.TargetKind != kind || cp.TargetID != target || !m.checkpointVisible(h, seq, cp) {
			continue
		}
		if best.ID == "" || m.checkpointOrder(cp, best) < 0 {
			best = cp
		}
	}
	if best.ID == "" {
		return best, ErrNotFound
	}
	return copyWorkspaceCheckpoint(best), nil
}
