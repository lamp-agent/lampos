// Package memstore implements the in-process session and run repository.
package memstore

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/lamp-agent/lampos/api"
	wireoutbox "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func finalCallEvent(e harness.SessionEvent) bool {
	return e.Call != nil && (e.Modality == api.AudioCall || e.Modality == api.VideoCall)
}

// The notification points to the authorized historical event. It contains no
// audio, image bytes, transcript text, object keys or signed retrieval URLs.
func callNotification(e harness.SessionEvent) contracts.RunEvent {
	raw, _ := json.Marshal(struct {
		ID       string       `json:"event_id"`
		Seq      uint64       `json:"seq_no"`
		CallID   string       `json:"call_id"`
		TurnID   string       `json:"turn_id"`
		Role     api.Role     `json:"role"`
		Modality api.Modality `json:"modality"`
	}{e.ID, e.Seq, e.Call.CallID, e.Call.TurnID, e.Role, e.Modality})
	return contracts.RunEvent{Type: "session.call_turn", Data: raw}
}

type history struct {
	drill            *drillHistory
	canvasMarkers    []*canvasRow
	planAnchors      []planAnchor
	forkCheckpointNo uint64
	summaryIndexes   []int
	segments         []historySegment
	tailStart        uint64
	ingress          map[string]memoryIngressReceipt
	queue            []string
	queueItems       map[string]contracts.QueueItem
	steers           []memorySteer
	session          harness.Session
	events           []harness.SessionEvent
	archived         bool
	coverage         uint64
	stream           []contracts.RunEvent
}

type Memory struct {
	inbox                map[api.Scope]map[string]api.ProactiveInboxItem
	mutations            map[api.Scope]*mutationState
	canvas               canvasState
	mediaJobs            map[string]*memoryMediaJob
	timelineOps          map[string]rewind.Operation
	missionUsage         map[string]missionUsage
	workspaceCheckpoints map[string]rewind.Checkpoint
	checkpointNumbers    map[string]uint64
	lastCheckpointNo     uint64
	swarmBudgets         map[string]*memSwarmBudget
	studio               *memoryStudioState
	plans                map[string][]plan.Ledger
	swarmGroups          map[string]*memorySwarm
	swarmMembers         map[string]*memorySwarm
	captureWebhook       func(wireoutbox.Event)
	drillWebhooks        []drillWebhookReceipt
	agents               *registry.Memory
	agentOnce            sync.Once
	agentInitErr         error
	mu                   sync.RWMutex
	primaries            map[api.Scope]string
	sessions             map[string]*history
	byEvent              map[string]harness.SessionEvent
	facts                map[string]harness.Memory
	memoryGen            map[api.Scope]uint64
	runs                 map[string]contracts.Run
	runOrder             []string
	usageReceipts        map[contracts.RunUsageKey]api.RunUsage
	innerCalls           map[innerMemoGroup][]contracts.InnerMemoRecord
}

func NewMemory() *Memory {
	return NewMemoryWithRegistry(nil)
}

func NewMemoryWithRegistry(agents *registry.Memory) *Memory {
	return &Memory{agents: agents, primaries: make(map[api.Scope]string), sessions: make(map[string]*history), byEvent: make(map[string]harness.SessionEvent)}
}

// AgentRegistry is shared with the gateway and execution kernel. Seed
// the built-in definitions once per development repository.
func (m *Memory) AgentRegistry() *registry.Memory {
	m.agentOnce.Do(func() {
		if m.agents == nil {
			m.agents = registry.NewMemory()
		}
		m.agents.BindSessionReader(func(owner api.Scope, agent, session string) bool {
			m.mu.RLock()
			defer m.mu.RUnlock()
			h := m.sessions[session]
			return h != nil && h.session.Owner == owner && h.session.AgentID == agent
		})
		m.agents.BindSpecialistVersionReader(func(owner api.Scope, session string) (int, bool) {
			m.mu.RLock()
			defer m.mu.RUnlock()
			h := m.sessions[session]
			if h == nil || h.session.Owner != owner {
				return 0, false
			}
			return h.session.SpecialistVersion, true
		})
		seeds, err := registry.Builtins()
		if err == nil {
			err = m.agents.Seed(context.Background(), seeds)
		}
		m.agentInitErr = err
	})
	return m.agents
}

func (m *Memory) EnsureDot(ctx context.Context, owner api.Scope) (harness.Dot, harness.Session, error) {
	s, err := m.OpenAgentSession(ctx, owner, harness.DefaultAgentID, "")
	if err != nil {
		return harness.Dot{}, harness.Session{}, err
	}
	return harness.Dot{ID: s.DotID, Owner: owner}, s, nil
}

func (m *Memory) CreateTask(ctx context.Context, s harness.Session) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.withTaskAgent(ctx, s, func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.createTaskLocked(s)
	})
}

func (m *Memory) createTaskLocked(s harness.Session) error {
	if s.ExternalSessionKey != "" {
		return api.ErrInvalid
	}
	if err := s.Validate(); err != nil {
		return err
	}
	if err := contracts.ValidateTitle(s.Title, true); err != nil {
		return err
	}
	if m.currentTimelineLocked(s.ID) != "" {
		return api.ErrConflict
	}
	if s.Kind != harness.Task || s.LastSeq != 0 || s.LatestSummaryEventID != "" || s.ForkedFromSessionID != "" || s.LineageRevision != 0 || s.ActiveHeadSeqNo != nil {
		return api.ErrInvalid
	}
	parent := m.sessions[m.primaries[s.Owner]]
	if parent == nil || parent.session.DotID != s.DotID {
		return contracts.ErrNotFound
	}
	if s.ParentSessionID != "" {
		if m.currentTimelineLocked(s.ParentSessionID) != "" {
			return api.ErrConflict
		}
		p, err := m.find(s.Owner, s.ParentSessionID)
		e, ok := m.byEvent[s.SpawnedFromEventID]
		if err != nil || !ok || e.SessionID != s.ParentSessionID || p.session.DotID != s.DotID || !p.includes(p.session.ActiveHead(), e.Seq) {
			return contracts.ErrNotFound
		}
	}
	if m.sessions[s.ID] != nil {
		return api.ErrConflict
	}
	m.sessions[s.ID] = newHistory(s)
	return nil
}

func (m *Memory) find(owner api.Scope, id string) (*history, error) {
	h := m.sessions[id]
	if h == nil || h.archived || h.session.Owner != owner {
		return nil, contracts.ErrNotFound
	}
	if err := h.session.ValidateIdentity(); err != nil {
		return nil, err
	}
	return h, nil
}

func (m *Memory) Get(ctx context.Context, owner api.Scope, id string) (harness.Session, error) {
	if err := ctx.Err(); err != nil {
		return harness.Session{}, err
	}
	m.mu.RLock()
	h, err := m.find(owner, id)
	if err != nil {
		m.mu.RUnlock()
		return harness.Session{}, err
	}
	session := copySession(h.session)
	m.mu.RUnlock()
	if err := m.loadSessionRevisions(ctx, owner, []*harness.Session{&session}); err != nil {
		return harness.Session{}, err
	}
	return session, nil
}

func (m *Memory) GetArchivedTask(ctx context.Context, owner api.Scope, id string) (harness.Session, error) {
	if err := owner.Validate(); err != nil {
		return harness.Session{}, err
	}
	if err := ctx.Err(); err != nil {
		return harness.Session{}, err
	}
	m.mu.RLock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != owner || !h.archived || h.session.Kind != harness.Task {
		m.mu.RUnlock()
		return harness.Session{}, contracts.ErrNotFound
	}
	s := copySession(h.session)
	m.mu.RUnlock()
	snap, err := m.AgentRegistry().Get(ctx, owner, s.AgentReference(), 0)
	if err != nil {
		return harness.Session{}, err
	}
	s.AgentVersion = snap.Version.Version
	return s, s.Validate()
}

func (m *Memory) ArchiveTask(ctx context.Context, owner api.Scope, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.sessions[id]
	if h == nil || h.session.Owner != owner {
		return contracts.ErrNotFound
	}
	if m.currentTimelineLocked(id) != "" {
		return api.ErrConflict
	}
	if err := h.session.CanDelete(); err != nil {
		return err
	}
	for _, r := range m.runs {
		if r.SessionID == id && !contracts.TerminalRun(r.Status) {
			return api.ErrConflict
		}
	}
	h.archived = true
	return nil
}

func (m *Memory) Append(ctx context.Context, e harness.SessionEvent, expected uint64) error {
	_, err := m.AppendEvent(ctx, e, expected)
	return err
}

func (m *Memory) AppendEvent(ctx context.Context, e harness.SessionEvent, expected uint64) (harness.SessionEvent, error) {
	if err := ctx.Err(); err != nil {
		return e, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.appendEventLocked(e, expected)
}

func (m *Memory) appendEventLocked(e harness.SessionEvent, expected uint64) (harness.SessionEvent, error) {
	h, err := m.find(e.Owner, e.SessionID)
	if err != nil {
		return e, err
	}
	if m.currentTimelineLocked(e.SessionID) != "" {
		return e, api.ErrConflict
	}
	if existing, ok := m.byEvent[e.ID]; ok {
		if contracts.SamePayload(existing, e) && h.includes(h.session.ActiveHead(), existing.Seq) {
			return contracts.CloneEvent(existing), nil
		}
		return e, fmt.Errorf("%w: event identity is in use", api.ErrConflict)
	}
	if e, err = contracts.PrepareEvent(h.session, e, expected, h.coverage); err != nil {
		return e, err
	}
	if e.Modality == api.Summary && !h.includes(h.session.ActiveHead(), e.CoveredThrough) {
		return e, api.ErrInvalid
	}
	if e.Call != nil {
		for _, v := range h.events {
			if v.Call != nil && v.Call.CallID == e.Call.CallID && v.Call.TurnID == e.Call.TurnID && v.Role == e.Role {
				return e, api.ErrConflict
			}
		}
	}
	e = contracts.CloneEvent(e)
	if h.session.ActiveHeadSeqNo != nil {
		h.segments = h.freezeThrough(h.session.ActiveHead())
		h.tailStart = e.Seq
		h.session.ActiveHeadSeqNo = nil
		h.session.LineageRevision++
	}
	m.byEvent[e.ID] = e
	h.events = append(h.events, e)
	h.session.LastSeq = e.Seq
	if finalCallEvent(e) {
		m.streamLocked(contracts.Run{SessionID: e.SessionID}, callNotification(e))
	}
	if e.Modality == api.Summary {
		h.summaryIndexes = append(h.summaryIndexes, len(h.events)-1)
		h.session.LatestSummaryEventID = e.ID
		h.coverage = e.CoveredThrough
	}
	return contracts.CloneEvent(e), nil
}

func (m *Memory) Recall(ctx context.Context, owner api.Scope, id string) (harness.Window, error) {
	if err := ctx.Err(); err != nil {
		return harness.Window{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(owner, id)
	if err != nil {
		return harness.Window{}, err
	}
	w := harness.Window{Head: h.session.LastSeq, LineageRevision: h.session.LineageRevision}
	if h.coverage > 0 {
		s := contracts.CloneEvent(m.byEvent[h.session.LatestSummaryEventID])
		if s.SessionID != id {
			s.SourceSessionID = s.SessionID
			s.SessionID = id
		}
		w.Summary = &s
	}
	h.visibleEvents(h.coverage, h.session.ActiveHead(), func(e harness.SessionEvent) bool {
		if e.Modality != api.Summary {
			w.Events = append(w.Events, contracts.CloneEvent(e))
		}
		return true
	})
	return w, nil
}

func (m *Memory) History(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]harness.SessionEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, err := m.find(owner, id)
	if err != nil {
		return nil, err
	}
	return h.eventPage(after, limit), nil
}

var _ contracts.Repository = (*Memory)(nil)
