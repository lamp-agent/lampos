package registry

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type agentRecord struct {
	owner      api.Scope // Empty only for system definitions.
	definition Definition
	current    Version
}
type Memory struct {
	mu                sync.Mutex
	agents            map[string]*agentRecord
	bindings          map[api.Scope]map[string]Binding
	hasSession        func(api.Scope, string, string) bool
	specialistVersion func(api.Scope, string) (int, bool)
	published         map[string]map[int]Version
}

func NewMemory() *Memory {
	return &Memory{agents: make(map[string]*agentRecord), bindings: make(map[api.Scope]map[string]Binding), published: make(map[string]map[int]Version)}
}

var _ Store = (*Memory)(nil)

func (m *Memory) Seed(ctx context.Context, in []Seed) error {
	seeds, err := prepareSeeds(in)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	available := make(map[string]bool, len(seeds))
	newPins := make(map[string]int, len(seeds))
	releases := make([]Seed, 0, len(seeds))
	for _, s := range seeds {
		d := s.Definition
		available[d.ID] = d.Archetype == TaskSpecialist
		if prior := m.agents[d.ID]; prior != nil {
			if prior.owner != (api.Scope{}) || prior.definition.Visibility != d.Visibility || prior.definition.Archetype != d.Archetype || prior.definition.Status != Active {
				return api.ErrConflict
			}
			if d.Visibility == PublicPlatform && prior.current.Version != d.LatestVersion {
				if archived, ok := m.published[d.ID][d.LatestVersion]; ok {
					if _, err := seedAdvances(s.Version, archived); err != nil {
						return err
					}
					continue
				}
			}
			apply, err := seedAdvances(s.Version, prior.current)
			if err != nil {
				return err
			}
			if !apply {
				continue
			}
		}
		newPins[d.ID] = s.Version.Version
		releases = append(releases, s)
	}
	for _, s := range releases {
		for _, ref := range s.Version.HandoffAgentIDs {
			id, pin, err := api.ParseAgentReference(ref)
			if err != nil {
				return err
			}
			if pin > 0 && newPins[id] != pin && m.published[id][pin].Version != pin {
				return ErrNotFound
			}
			prior := m.agents[id]
			if !available[id] && (prior == nil || prior.definition.Visibility != System && prior.definition.Visibility != PublicPlatform || prior.definition.Archetype != TaskSpecialist || prior.definition.Status != Active) {
				return ErrNotFound
			}
		}
	}
	now := time.Now().UTC()
	for _, s := range releases {
		d, v := s.Definition, s.Version
		d.CreatedAt, d.UpdatedAt, v.CreatedAt = now, now, now
		if prior := m.agents[d.ID]; prior != nil {
			d.CreatedAt = prior.definition.CreatedAt
		}
		m.agents[d.ID] = &agentRecord{definition: d, current: v}
		if d.Visibility == PublicPlatform {
			if m.published[d.ID] == nil {
				m.published[d.ID] = map[int]Version{}
			}
			m.published[d.ID][v.Version] = cloneVersion(v)
		}
	}
	return nil
}
func visible(r *agentRecord, o api.Scope) bool {
	return r != nil && r.definition.Status == Active && (r.definition.Visibility == System || r.definition.Visibility == PublicPlatform || r.owner == o ||
		r.owner.TenantID == o.TenantID && r.definition.Visibility == Public)
}
func authorize(ctx context.Context, o api.Scope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return o.Validate()
}
func (m *Memory) List(ctx context.Context, o api.Scope) ([]Definition, error) {
	if err := authorize(ctx, o); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	result := []Definition{}
	for _, r := range m.agents {
		if visible(r, o) {
			result = append(result, r.definition)
		}
	}
	slices.SortFunc(result, func(a, b Definition) int { return strings.Compare(a.ID, b.ID) })
	return result, nil
}
func (m *Memory) targets(o api.Scope, v Version) error {
	for _, ref := range v.HandoffAgentIDs {
		id, pin, err := api.ParseAgentReference(ref)
		if err != nil {
			return err
		}
		target := m.agents[id]
		if pin > 0 && m.published[id][pin].Version == 0 {
			return ErrNotFound
		}
		if !visible(target, o) {
			return ErrNotFound
		}
		if target.definition.Archetype != TaskSpecialist {
			return ErrUnauthorizedForAgent
		}
	}
	return nil
}
func (m *Memory) Create(ctx context.Context, o api.Scope, d Definition, v Version) (Snapshot, error) {
	if err := authorize(ctx, o); err != nil {
		return Snapshot{}, err
	}
	d, v, err := prepareCreate(o, d, v)
	if err != nil {
		return Snapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.agents[d.ID]; ok {
		return Snapshot{}, api.ErrConflict
	}
	if err := m.targets(o, v); err != nil {
		return Snapshot{}, err
	}
	now := time.Now().UTC()
	d.CreatedAt, d.UpdatedAt, v.CreatedAt = now, now, now
	m.agents[d.ID] = &agentRecord{owner: o, definition: d, current: v}
	b := Binding{AgentID: d.ID, CreatedAt: now, UpdatedAt: now}
	m.setBinding(o, b)
	return Snapshot{Definition: d, Version: cloneVersion(v), Binding: b}, nil
}
func (m *Memory) Publish(ctx context.Context, o api.Scope, id string, v Version, expected ...int) (Version, error) {
	if err := authorize(ctx, o); err != nil {
		return Version{}, err
	}
	if api.IsSystemAgentID(id) {
		return Version{}, ErrUnauthorizedForAgent
	}
	v, err := prepareVersion(id, v)
	if err != nil {
		return Version{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.agents[id]
	if !visible(r, o) {
		return Version{}, ErrNotFound
	}
	if r.owner != o || r.definition.Visibility == System {
		return Version{}, ErrUnauthorizedForAgent
	}
	if err := checkExpectedVersion(r.definition.LatestVersion, expected); err != nil {
		return Version{}, err
	}
	if err := m.targets(o, v); err != nil {
		return Version{}, err
	}
	v.Version = r.definition.LatestVersion + 1
	v.CreatedAt = time.Now().UTC()
	r.current = v
	r.definition.UpdatedAt, r.definition.LatestVersion = v.CreatedAt, v.Version
	return cloneVersion(v), nil
}

func (m *Memory) snapshot(ctx context.Context, o api.Scope, id string, version int, installed bool) (Snapshot, error) {
	if err := authorize(ctx, o); err != nil {
		return Snapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked(o, id, version, installed)
}

func (m *Memory) snapshotLocked(o api.Scope, ref string, version int, installed bool) (Snapshot, error) {
	id, pin, err := api.ParseAgentReference(ref)
	if err != nil || version < 0 {
		return Snapshot{}, api.ErrInvalid
	}
	r := m.agents[id]
	if !visible(r, o) {
		return Snapshot{}, ErrNotFound
	}
	b, ok := m.bindings[o][id]
	var v Version
	if r.definition.Visibility == PublicPlatform {
		b = Binding{AgentID: id}
		if pin != 0 && pin != r.current.Version {
			prior, ok := m.published[id][pin]
			if !ok {
				return Snapshot{}, ErrNotFound
			}
			v = pinnedPlatformVersion(r.current, prior)
		} else {
			v = cloneVersion(r.current)
		}
	} else {
		if installed && !ok {
			return Snapshot{}, ErrNotFound
		}
		v = cloneVersion(r.current)
	}
	if version != 0 && version != v.Version {
		return Snapshot{}, api.ErrConflict
	}
	return Snapshot{Definition: r.definition, Version: v, Binding: b}, nil
}
func (m *Memory) Get(ctx context.Context, o api.Scope, id string, version int) (Snapshot, error) {
	return m.snapshot(ctx, o, id, version, false)
}
func (m *Memory) Resolve(ctx context.Context, o api.Scope, id string, version int) (Snapshot, error) {
	return m.snapshot(ctx, o, id, version, true)
}
func (m *Memory) Bindings(ctx context.Context, o api.Scope) ([]Binding, error) {
	if err := authorize(ctx, o); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	result := []Binding{}
	for id, b := range m.bindings[o] {
		if visible(m.agents[id], o) {
			result = append(result, b)
		}
	}
	slices.SortFunc(result, func(a, b Binding) int { return strings.Compare(a.AgentID, b.AgentID) })
	return result, nil
}
func (m *Memory) setBinding(o api.Scope, b Binding) {
	if m.bindings[o] == nil {
		m.bindings[o] = map[string]Binding{}
	}
	m.bindings[o][b.AgentID] = b
}
func (m *Memory) install(ctx context.Context, o api.Scope, id string, opts InstallOptions, ifAbsent bool) (Binding, error) {
	if err := authorize(ctx, o); err != nil {
		return Binding{}, err
	}
	if err := validateInstall(id, opts); err != nil {
		return Binding{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.agents[id]
	if !visible(r, o) {
		return Binding{}, ErrNotFound
	}
	if opts.ExpectedVersion != 0 && opts.ExpectedVersion != r.current.Version {
		return Binding{}, api.ErrConflict
	}
	b, ok := m.bindings[o][id]
	if ok && (ifAbsent || b.CustomPersonaOverride == opts.CustomPersonaOverride) {
		return b, nil
	}
	now := time.Now().UTC()
	if !ok {
		b = Binding{AgentID: id, CreatedAt: now}
	}
	b.CustomPersonaOverride, b.UpdatedAt = opts.CustomPersonaOverride, now
	m.setBinding(o, b)
	return b, nil
}
func (m *Memory) Install(ctx context.Context, o api.Scope, id string, opts InstallOptions) (Binding, error) {
	return m.install(ctx, o, id, opts, false)
}
func (m *Memory) EnsureInstalled(ctx context.Context, o api.Scope, id string) (Binding, error) {
	return m.install(ctx, o, id, InstallOptions{}, true)
}

// WithSessionBinding serializes the in-memory session insertion with resolution
// of the current binding and version. The session store acquires its lock inside fn.
func (m *Memory) WithSessionBinding(ctx context.Context, o api.Scope, id string, fn func(Definition, Binding, int) (string, error)) error {
	if err := authorize(ctx, o); err != nil {
		return err
	}
	if api.IsSystemAgentID(id) {
		return ErrUnauthorizedForAgent
	}
	if !api.ValidAgentID(id) || fn == nil {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.agents[id]
	if !visible(r, o) {
		return ErrNotFound
	}
	b, ok := m.bindings[o][id]
	if !ok {
		if id != DefaultAgentID || r.definition.Visibility != System {
			return ErrNotFound
		}
		now := time.Now().UTC()
		b = Binding{AgentID: id, CreatedAt: now, UpdatedAt: now}
	}
	primary, err := fn(r.definition, b, r.current.Version)
	if err != nil {
		return err
	}
	if primary != "" && primary != b.PrimarySessionID {
		if r.definition.Archetype != Companion || b.PrimarySessionID != "" {
			return api.ErrConflict
		}
		b.PrimarySessionID, b.UpdatedAt = primary, time.Now().UTC()
	}
	m.setBinding(o, b)
	return nil
}

// WithInstalledAgents resolves all requested agents under one lock. The callback
// may acquire the session store lock to commit a handoff against these policies.
func (m *Memory) WithInstalledAgents(ctx context.Context, owner api.Scope, ids []string, fn func(map[string]Snapshot) error) error {
	if err := authorize(ctx, owner); err != nil {
		return err
	}
	if fn == nil || len(ids) == 0 || len(ids) > 256 {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := make(map[string]Snapshot, len(ids))
	for _, id := range ids {
		if _, ok := current[id]; ok {
			continue
		}
		snap, err := m.snapshotLocked(owner, id, 0, true)
		if err != nil {
			return err
		}
		current[id] = snap
	}
	return fn(current)
}

// InstallEvaluationAgent copies the authorized current policy into a trial's isolated memory store.
func (m *Memory) InstallEvaluationAgent(ctx context.Context, owner api.Scope, s Snapshot) error {
	if err := authorize(ctx, owner); err != nil {
		return err
	}
	d, v := s.Definition, s.Version
	if !api.ValidAgentID(d.ID) || d.ID != v.AgentID || v.Version < 1 || d.LatestVersion != v.Version || d.Status != Active ||
		d.Archetype != TaskSpecialist && d.Archetype != Companion ||
		(d.Visibility == System) != (d.OwnerUserID == "") || api.IsSystemAgentID(d.ID) != (d.Visibility == PublicPlatform) || d.Visibility == PublicPlatform && (d.OwnerUserID != System || d.Archetype != TaskSpecialist) || !slices.Contains([]string{Public, Private, System, PublicPlatform}, d.Visibility) {
		return api.ErrInvalid
	}
	number, created := v.Version, v.CreatedAt
	v.Version, v.CreatedAt = 0, time.Time{}
	v, err := prepareVersion(d.ID, v)
	if err != nil {
		return err
	}
	if !api.IsSystemAgentID(d.ID) {
		if err = validateInstall(d.ID, InstallOptions{CustomPersonaOverride: s.Binding.CustomPersonaOverride}); err != nil {
			return err
		}
	} else if s.Binding.CustomPersonaOverride != "" {
		return ErrUnauthorizedForAgent
	}
	v.Version, v.CreatedAt = number, created
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.agents[d.ID]; r != nil {
		prior := r.current
		prior.CreatedAt = created
		if !visible(r, owner) || r.definition.Archetype != d.Archetype || r.definition.Visibility != d.Visibility || !reflect.DeepEqual(prior, v) {
			return api.ErrConflict
		}
	} else {
		record := &agentRecord{definition: d, current: v}
		if d.Visibility != System && d.Visibility != PublicPlatform {
			record.owner = owner
			record.definition.OwnerUserID = owner.UserID
		}
		m.agents[d.ID] = record
	}
	now := time.Now().UTC()
	b := m.bindings[owner][d.ID]
	if b.AgentID == "" {
		b = Binding{AgentID: d.ID, CreatedAt: now}
	}
	b.CustomPersonaOverride, b.UpdatedAt = s.Binding.CustomPersonaOverride, now
	m.setBinding(owner, b)
	return nil
}
