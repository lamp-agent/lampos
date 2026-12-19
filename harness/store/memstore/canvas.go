package memstore

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) advancedCanvasHead(ctx context.Context, before harness.Session) (harness.Session, error) {
	var current harness.Session
	err := m.AgentRegistry().WithInstalledAgents(ctx, before.Owner, []string{before.AgentID}, func(installed map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		h, err := m.find(before.Owner, before.ID)
		if err != nil {
			return err
		}
		current = copySession(h.session)
		current.AgentVersion = installed[before.AgentID].Version.Version
		if !contracts.CanAdvanceCanvas(before, current) ||
			before.LineageRevision != current.LineageRevision && h.includes(current.LastSeq, before.LastSeq) {
			return api.ErrConflict
		}
		start, _ := slices.BinarySearchFunc(h.canvasMarkers, before.LastSeq+1, compareCanvasSeq)
		if uint64(len(h.canvasMarkers)-start) != current.LastSeq-before.LastSeq {
			return api.ErrConflict
		}
		return nil
	})
	return current, err
}

type canvasRow struct {
	doc         wire.Document
	rev         wire.Revision
	seq         uint64
	source      string
	fingerprint string
}

func compareCanvasSeq(row *canvasRow, seq uint64) int { return cmp.Compare(row.seq, seq) }

type canvasState struct {
	docs map[string][]*canvasRow
	ops  map[string]*canvasRow
}

// Keep the installation and the data read in the same authorization window.
func (m *Memory) withCanvasRead(ctx context.Context, o api.Scope, sid string, read func(*history) error) error {
	m.mu.RLock()
	h, err := m.find(o, sid)
	if err != nil {
		m.mu.RUnlock()
		return err
	}
	agent := h.session.AgentID
	m.mu.RUnlock()
	return m.AgentRegistry().WithInstalledAgents(ctx, o, []string{agent}, func(_ map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		h, err := m.find(o, sid)
		if err != nil {
			return err
		}
		return read(h)
	})
}

func (m *Memory) CanvasRevisionVisible(ctx context.Context, o api.Scope, sid, id string, rev int) (bool, error) {
	if rev < 1 || !contracts.ValidID(id) {
		return false, api.ErrInvalid
	}
	var visible bool
	err := m.withCanvasRead(ctx, o, sid, func(h *history) error { visible = len(m.canvasRows(h, id, rev, 0, 1)) != 0; return nil })
	return visible, err
}

func (h *history) seesCanvas(row *canvasRow) bool {
	ok := false
	h.visitSegments(h.session.ActiveHead(), func(seg historySegment) bool {
		ok = seg.source.session.ID == row.source && seg.first <= row.seq && row.seq <= seg.last
		return !ok && seg.first <= row.seq
	})
	return ok
}

func (m *Memory) canvasRows(h *history, id string, revision, before, limit int) []*canvasRow {
	var result []*canvasRow
	rows := m.canvas.docs[id]
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if revision > 0 && row.rev.Revision != revision || before > 0 && row.rev.Revision >= before || !h.seesCanvas(row) {
			continue
		}
		result = append(result, row)
		if len(result) == limit {
			break
		}
	}
	return result
}

func (m *Memory) canvasCurrent(h *history, id string, rev int) wire.Document {
	rows := m.canvasRows(h, id, rev, 0, 1)
	if len(rows) == 0 {
		return wire.Document{}
	}
	d := rows[0].doc
	d.SessionID = h.session.ID
	return d
}

func (m *Memory) ReadCanvas(ctx context.Context, o api.Scope, sid, id string, rev int) (wire.Document, error) {
	var doc wire.Document
	if rev < 0 || !contracts.ValidID(id) {
		return doc, api.ErrInvalid
	}
	err := m.withCanvasRead(ctx, o, sid, func(h *history) error {
		doc = m.canvasCurrent(h, id, rev)
		if doc.ID == "" {
			return contracts.ErrNotFound
		}
		return nil
	})
	return doc, err
}

func (m *Memory) CanvasHistory(ctx context.Context, o api.Scope, sid, id string, before, limit int) ([]wire.Revision, error) {
	if !contracts.ValidID(id) || before < 0 || contracts.ValidPage(limit) != nil {
		return nil, api.ErrInvalid
	}
	out := make([]wire.Revision, 0)
	err := m.withCanvasRead(ctx, o, sid, func(h *history) error {
		if m.canvasCurrent(h, id, 0).ID == "" {
			return contracts.ErrNotFound
		}
		size := 0
		for _, r := range m.canvasRows(h, id, 0, before, limit) {
			rev := r.rev
			if !contracts.IncludeCanvasRevision(&size, rev) {
				break
			}
			rev.Hunks = contracts.CloneHunks(rev.Hunks)
			out = append(out, rev)
		}
		return nil
	})
	return out, err
}

func (m *Memory) WriteCanvas(ctx context.Context, o api.Scope, sid string, a wire.Actor, e wire.Edit) (wire.Document, error) {
	var out wire.Document
	if !api.ValidAgentID(a.AgentID) {
		return out, api.ErrForbidden
	}
	err := m.AgentRegistry().WithInstalledAgents(ctx, o, []string{a.AgentID}, func(bind map[string]registry.Snapshot) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		h, err := m.find(o, sid)
		if err != nil {
			return err
		}
		s := h.session
		s.AgentVersion = bind[a.AgentID].Version.Version
		if err = contracts.CheckCanvasEdit(ctx, s, a, e); err != nil {
			return err
		}
		if m.currentTimelineLocked(sid) != "" {
			return api.ErrConflict
		}
		if a.Type == wire.Agent {
			if !contracts.CanvasGranted(bind[a.AgentID].Version.ToolPolicy, e.Action) {
				return api.ErrForbidden
			}
			if _, err = m.leaseLocked(ctx, contracts.CanvasClaim(s, a)); err != nil {
				return err
			}
		}
		key := sid + "/" + e.OperationID
		fp := contracts.CanvasFingerprint(a, e)
		if old := m.canvas.ops[key]; old != nil {
			if old.fingerprint != fp || !h.seesCanvas(old) {
				return api.ErrConflict
			}
			out = old.doc
			return nil
		}
		cur := m.canvasCurrent(h, e.CanvasID, 0)
		base := cur
		if e.Action == "patch" && cur.CurrentRevision != e.BaseRevision {
			base = m.canvasCurrent(h, e.CanvasID, e.BaseRevision)
		}
		doc, rev, err := contracts.CanvasMutation(s, a, e, cur, base, len(m.canvas.docs[e.CanvasID]), time.Now().UTC())
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if a.Type == wire.Agent {
			if _, err = m.leaseLocked(ctx, contracts.CanvasClaim(s, a)); err != nil {
				return err
			}
		}
		ev, stream := contracts.CanvasEffect(s, doc, e.Action)
		ev, err = m.appendEventLocked(ev, s.LastSeq)
		if err != nil {
			return err
		}
		if m.canvas.docs == nil {
			m.canvas.docs = make(map[string][]*canvasRow)
			m.canvas.ops = make(map[string]*canvasRow)
		}
		row := &canvasRow{doc: doc, rev: rev, seq: ev.Seq, source: sid, fingerprint: fp}
		h.canvasMarkers = append(h.canvasMarkers, row)
		m.canvas.docs[doc.ID] = append(m.canvas.docs[doc.ID], row)
		m.canvas.ops[key] = row
		m.bumpMutationLocked(o)
		m.streamLocked(contracts.Run{SessionID: sid, ID: a.RunID}, stream)
		out = doc
		return nil
	})
	return out, err
}
