package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type planAnchor struct {
	seq      uint64
	run      string
	revision int
}

func (m *Memory) EvalDocumentStateAt(ctx context.Context, owner api.Scope, sid string, before, lineage uint64) (contracts.HarvestDocumentState, error) {
	var state contracts.HarvestDocumentState
	if owner.Validate() != nil || !contracts.ValidID(sid) || before == 0 {
		return state, api.ErrInvalid
	}
	m.mu.RLock()
	h := m.sessions[sid]
	if h == nil || h.session.Owner != owner {
		m.mu.RUnlock()
		return state, contracts.ErrNotFound
	}
	agent := h.session.AgentID
	m.mu.RUnlock()
	err := m.AgentRegistry().WithInstalledAgents(ctx, owner, []string{agent}, func(_ map[string]registry.Snapshot) error {
		m.mu.RLock()
		defer m.mu.RUnlock()
		h := m.sessions[sid]
		if h == nil || h.session.Owner != owner || h.session.AgentID != agent {
			return contracts.ErrNotFound
		}
		if err := contracts.CheckSessionParticipant(ctx, h.session, m.sessionParticipantLocked); err != nil {
			return err
		}
		if h.session.LineageRevision != lineage || !h.includes(h.session.ActiveHead(), before) {
			return api.ErrConflict
		}
		// Each segment points to an immutable range of one authorized physical
		// session. The latest visible marker for an ID supplies its exact text.
		docs := make(map[string]canvas.Document)
		var err error
		h.visitSegments(before-1, func(seg historySegment) bool {
			rows := seg.source.canvasMarkers
			first, _ := slices.BinarySearchFunc(rows, seg.first, compareCanvasSeq)
			for _, row := range rows[first:] {
				if row.seq > seg.last {
					break
				}
				doc := row.doc
				doc.SessionID = sid
				docs[doc.ID] = doc
				if len(docs) > contracts.MaxHarvestCanvases {
					err = fmt.Errorf("%w: too many canvases to export", api.ErrInvalid)
					return false
				}
			}
			anchors := seg.source.planAnchors
			for i := len(anchors) - 1; i >= 0; i-- {
				a := anchors[i]
				if a.seq < seg.first || a.seq > seg.last {
					continue
				}
				latest := copyPlan(&m.plans[a.run][a.revision-1])
				state.Plan = &latest
				break
			}
			return true
		})
		for _, doc := range docs {
			state.Canvases = append(state.Canvases, doc)
		}
		slices.SortFunc(state.Canvases, func(a, b canvas.Document) int { return strings.Compare(a.ID, b.ID) })
		return err
	})
	if err != nil {
		return contracts.HarvestDocumentState{}, err
	}
	if !state.Plan.Open() {
		state.Plan = nil
	}
	return state, nil
}

// RunOverridesAt returns the settings recorded for the run that committed
// this user event. Legacy and realtime turns may have no associated run.
func (m *Memory) RunOverridesAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (json.RawMessage, error) {
	return m.evalTurnField(ctx, owner, sessionID, originSeq, false)
}

func (m *Memory) EvalPromptAt(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64) (string, error) {
	v, err := m.evalTurnField(ctx, owner, sessionID, originSeq, true)
	return string(v), err
}

func (m *Memory) evalTurnField(ctx context.Context, owner api.Scope, sessionID string, originSeq uint64, prompt bool) (json.RawMessage, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if originSeq == 0 {
		return nil, api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	session := m.sessions[sessionID]
	if session == nil || session.session.Owner != owner {
		return nil, contracts.ErrNotFound
	}
	for i := len(m.runOrder) - 1; i >= 0; i-- {
		run := m.runs[m.runOrder[i]]
		if run.Owner != owner || run.SessionID != sessionID || run.Status != contracts.RunCompleted {
			continue
		}
		var origin struct {
			OriginSeq uint64
			Prompt    string `json:"eval_system_prompt"`
		}
		if json.Unmarshal(run.Checkpoint, &origin) == nil && origin.OriginSeq == originSeq {
			if prompt {
				return []byte(origin.Prompt), nil
			}
			return bytes.Clone(run.Overrides), nil
		}
	}
	return nil, nil
}

func copyPlan(l *plan.Ledger) plan.Ledger {
	copy := *l
	copy.Items = slices.Clone(l.Items)
	return copy
}
