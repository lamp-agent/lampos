package memstore

import (
	"context"
	"errors"
	"sort"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (m *Memory) OpenAgentSession(ctx context.Context, owner api.Scope, agent, title string, requestSessionID ...string) (harness.Session, error) {
	desired, err := contracts.RequestedSessionID(requestSessionID)
	if err != nil {
		return harness.Session{}, err
	}
	if err := owner.Validate(); err != nil {
		return harness.Session{}, err
	}
	if api.IsSystemAgentID(agent) {
		return harness.Session{}, api.ErrUnauthorizedForAgent
	}
	if !api.ValidAgentID(agent) {
		return harness.Session{}, api.ErrInvalid
	}
	if err := contracts.ValidateTitle(title, true); err != nil {
		return harness.Session{}, err
	}
	catalog := m.AgentRegistry()
	if m.agentInitErr != nil {
		return harness.Session{}, m.agentInitErr
	}
	if agent != harness.DefaultAgentID {
		if _, _, err := m.EnsureDot(ctx, owner); err != nil {
			return harness.Session{}, err
		}
	}
	var session harness.Session
	err = catalog.WithSessionBinding(ctx, owner, agent, func(def registry.Definition, b registry.Binding, version int) (string, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if m.sessions == nil {
			m.primaries = make(map[api.Scope]string)
			m.sessions = make(map[string]*history)
			m.byEvent = make(map[string]harness.SessionEvent)
		}
		if b.PrimarySessionID != "" {
			h, err := m.find(owner, b.PrimarySessionID)
			if err != nil {
				return "", err
			}
			if h.session.Kind != harness.Primary || h.session.AgentID != agent {
				return "", api.ErrConflict
			}
			session = copySession(h.session)
			session.AgentVersion = version
			return session.ID, nil
		}
		dot := harness.Dot{Owner: owner}
		if id := m.primaries[owner]; id != "" {
			dot.ID = m.sessions[id].session.DotID
		} else {
			dot.ID = contracts.NewID()
		}
		session = harness.Session{ID: contracts.NewID(), DotID: dot.ID, Owner: owner, AgentID: agent, AgentVersion: version, Topology: "DIRECT"}
		switch def.Archetype {
		case registry.Companion:
			session.Kind = harness.Primary
			if agent == harness.DefaultAgentID {
				m.primaries[owner] = session.ID
			}
			m.sessions[session.ID] = newHistory(session)
			return session.ID, nil
		case registry.TaskSpecialist:
			if desired != "" {
				if m.currentTimelineLocked(desired) != "" {
					return "", api.ErrConflict
				}
				if existing := m.sessions[desired]; existing != nil {
					if existing.archived || existing.session.Owner != owner || existing.session.AgentID != agent || existing.session.Kind != harness.Task || existing.session.ParentSessionID != "" || existing.session.ForkedFromSessionID != "" {
						return "", api.ErrConflict
					}
					session = copySession(existing.session)
					session.AgentVersion = version
					return "", nil
				}
				session.ID = desired
			}
			session.Kind, session.Title = harness.Task, title
			m.sessions[session.ID] = newHistory(session)
			return "", nil
		default:
			return "", registry.ErrUnauthorizedForAgent
		}
	})
	return session, err
}

func newHistory(s harness.Session) *history {
	s.AgentVersion = 0
	if s.Topology == "" {
		s.Topology = "DIRECT"
	}
	return &history{session: s}
}

// Hydrate a whole listing at one registry revision per agent, so sessions
// for the same agent cannot disagree if a publication races with the read.
func (m *Memory) loadSessionRevisions(ctx context.Context, owner api.Scope, rows []*harness.Session) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]string, len(rows))
	for i, s := range rows {
		ids[i] = s.AgentReference()
	}
	return m.AgentRegistry().WithInstalledAgents(ctx, owner, ids, func(current map[string]registry.Snapshot) error {
		for _, s := range rows {
			*s = copySession(*s)
			s.AgentVersion = current[s.AgentReference()].Version.Version
			if err := s.Validate(); err != nil {
				return err
			}
		}
		return nil
	})
}

// The registry held by WithInstalledAgents is always acquired before m.mu.
// A concurrent publication therefore either precedes authorization or follows
// the atomic child/session creation.
func (m *Memory) withTaskAgent(ctx context.Context, s harness.Session, create func() error) error {
	if err := s.Validate(); err != nil {
		return err
	}
	m.mu.RLock()
	base := m.sessions[m.primaries[s.Owner]]
	owned := base != nil && base.session.DotID == s.DotID
	var parentID string
	if owned && s.ParentSessionID != "" {
		parent, err := m.find(s.Owner, s.ParentSessionID)
		owned = err == nil && parent.session.DotID == s.DotID && parent.session.AppID == s.AppID
		if owned {
			parentID = parent.session.AgentID
		}
	}
	m.mu.RUnlock()
	if !owned {
		return contracts.ErrNotFound
	}

	if api.IsSystemAgentID(parentID) {
		return registry.ErrUnauthorizedForAgent
	}
	ids := []string{s.AgentReference()}
	if parentID != "" && parentID != s.AgentID {
		ids = append(ids, parentID)
	}
	err := m.AgentRegistry().WithInstalledAgents(ctx, s.Owner, ids, func(current map[string]registry.Snapshot) error {
		target := current[s.AgentReference()]
		if target.Version.Version != s.AgentVersion {
			return api.ErrConflict
		}
		if parentID != "" && parentID != s.AgentID {
			if target.Definition.Archetype != registry.TaskSpecialist || !registry.GrantsHandoff(current[parentID].Version.HandoffAgentIDs, s.AgentID, s.SpecialistVersion) {
				return registry.ErrUnauthorizedForAgent
			}
		}
		return create()
	})
	if errors.Is(err, registry.ErrNotFound) {
		return registry.ErrUnauthorizedForAgent
	}
	return err
}

func (m *Memory) SystemDelegationSourceVisible(ctx context.Context, o api.Scope, sid, eid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.systemSourceVisibleLocked(o, sid, eid)
}

func (m *Memory) systemSourceVisibleLocked(o api.Scope, sid, eid string) (bool, error) {
	h, err := m.find(o, sid)
	if err != nil {
		return false, err
	}
	e, ok := m.byEvent[eid]
	return ok && e.SessionID == sid && e.DotID == h.session.DotID && e.Owner == o && h.includes(h.session.ActiveHead(), e.Seq), nil
}

func (m *Memory) ListTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]harness.Session, error) {
	if err := contracts.ValidateTaskPage(owner, afterID, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.RLock()
	out := make([]harness.Session, 0)
	for id, h := range m.sessions {
		s := h.session
		if s.Owner == owner && s.Kind == harness.Task && !h.archived && id > afterID {
			out = append(out, s)
		}
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	rows := make([]*harness.Session, len(out))
	for i := range out {
		rows[i] = &out[i]
	}
	if err := m.loadSessionRevisions(ctx, owner, rows); err != nil {
		return nil, err
	}
	return out, nil
}

func (m *Memory) RenameTask(ctx context.Context, owner api.Scope, id, title string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := contracts.ValidateTitle(title, false); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h, err := m.find(owner, id)
	if err != nil {
		return err
	}
	if h.session.Kind != harness.Task {
		return api.ErrForbidden
	}
	h.session.Title = title
	return nil
}
