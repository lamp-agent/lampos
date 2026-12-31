package memstore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type coreBlockKey struct {
	owner   api.Scope
	agentID string
}

type memoryStudioState struct {
	cores     map[coreBlockKey]contracts.MemoryCoreBlock
	salience  map[string]int
	forgotten map[string]struct{}
	anchors   map[evidenceKey][]api.EvidenceAnchor
}

func (m *Memory) studioStateLocked() *memoryStudioState {
	if m.studio == nil {
		m.studio = &memoryStudioState{
			cores:     make(map[coreBlockKey]contracts.MemoryCoreBlock),
			salience:  make(map[string]int),
			forgotten: make(map[string]struct{}),
			anchors:   make(map[evidenceKey][]api.EvidenceAnchor),
		}
	}
	return m.studio
}

func deterministicStudioUUID(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	sum[6] = (sum[6] & 0x0f) | 0x40
	sum[8] = (sum[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

// ReadMemoryCore reads the owner's user-global or agent-scoped core memory block.
func (m *Memory) ReadMemoryCore(ctx context.Context, owner api.Scope, agentID string) (contracts.MemoryCoreBlock, error) {
	if err := owner.Validate(); err != nil {
		return contracts.MemoryCoreBlock{}, err
	}
	if agentID != "" && !api.ValidAgentID(agentID) {
		return contracts.MemoryCoreBlock{}, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return contracts.MemoryCoreBlock{}, err
	}
	scope := harness.UserGlobal
	if agentID != "" {
		scope = harness.AgentScoped
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.studio != nil {
		if b, ok := m.studio.cores[coreBlockKey{owner: owner, agentID: agentID}]; ok {
			return b, nil
		}
	}
	return contracts.MemoryCoreBlock{
		Scope:      scope,
		AgentID:    agentID,
		Content:    "",
		Version:    0,
		TokenCount: 0,
	}, nil
}

// WriteMemoryCore atomically saves the owner's core block. An expected version of zero requires a new block.
func (m *Memory) WriteMemoryCore(ctx context.Context, owner api.Scope, agentID string, expectedVersion *int, content string) (contracts.MemoryCoreBlock, error) {
	if err := owner.Validate(); err != nil {
		return contracts.MemoryCoreBlock{}, err
	}
	if agentID != "" && !api.ValidAgentID(agentID) {
		return contracts.MemoryCoreBlock{}, api.ErrInvalid
	}
	if (expectedVersion != nil && *expectedVersion < 0) || !utf8.ValidString(content) || len(content) < 1 || len(content) > contracts.MaxStudioCoreBytes {
		return contracts.MemoryCoreBlock{}, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return contracts.MemoryCoreBlock{}, err
	}
	scope := harness.UserGlobal
	if agentID != "" {
		scope = harness.AgentScoped
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.studioStateLocked()
	key := coreBlockKey{owner: owner, agentID: agentID}
	prev, exists := st.cores[key]
	if expectedVersion != nil && ((*expectedVersion == 0 && exists) || (*expectedVersion > 0 && (!exists || prev.Version != *expectedVersion))) {
		return contracts.MemoryCoreBlock{}, api.ErrConflict
	}
	updated := contracts.MemoryCoreBlock{
		Scope:      scope,
		AgentID:    agentID,
		Content:    content,
		Version:    prev.Version + 1,
		TokenCount: len(content),
	}
	st.cores[key] = updated
	m.bumpMemoryGenerationLocked(owner)
	return updated, nil
}

func normalizeStudioKind(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "ALL":
		return "", nil
	case "FACT", harness.MemorySemantic:
		return harness.MemorySemantic, nil
	case harness.MemoryProcedural:
		return harness.MemoryProcedural, nil
	default:
		return "", api.ErrInvalid
	}
}

func storedStudioKind(kind string) string {
	if kind == "" || kind == "FACT" {
		return harness.MemorySemantic
	}
	return kind
}

func (m *Memory) studioSalienceLocked(id string) int {
	if m.studio != nil {
		if score, ok := m.studio.salience[id]; ok {
			return score
		}
	}
	return 5
}

// ListFacts returns active memories belonging solely to owner, filtered by query and kind.
func (m *Memory) ListFacts(ctx context.Context, owner api.Scope, query, kind string, limit int) ([]contracts.StudioMemoryRecord, error) {
	return m.ListFactsRange(ctx, owner, query, kind, limit, false, nil)
}

// ListFactsRange includes superseded records only on explicit request.
// Forgotten records are removed from facts and fenced against re-insertion.
func (m *Memory) ListFactsRange(ctx context.Context, owner api.Scope, query, kind string, limit int, history bool, window *harness.MemoryRange) ([]contracts.StudioMemoryRecord, error) {
	return m.ListStudioFacts(ctx, owner, contracts.StudioFilter{Query: query, Kind: kind, Limit: limit, History: history, Window: window})
}

// ListStudioFacts matches source titles without inspecting URLs or excerpts.
func (m *Memory) ListStudioFacts(ctx context.Context, owner api.Scope, filter contracts.StudioFilter) ([]contracts.StudioMemoryRecord, error) {
	if !filter.Window.Valid() || filter.AgentID != "" && !api.ValidAgentID(filter.AgentID) {
		return nil, api.ErrInvalid
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	normKind, err := normalizeStudioKind(filter.Kind)
	if err != nil {
		return nil, err
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, 100)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimSpace(filter.Query))
	title := strings.ToLower(strings.TrimSpace(filter.SourceTitle))
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]contracts.StudioMemoryRecord, 0)
	for _, f := range m.facts {
		if f.Owner != owner || filter.AgentID != "" && f.AgentID != filter.AgentID || (!filter.History && f.SupersededAt != nil) || !matchMemoryTime(f, filter.Window) {
			continue
		}
		f.Kind = storedStudioKind(f.Kind)
		if normKind != "" && f.Kind != normKind {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(f.Fact), q) && !strings.Contains(strings.ToLower(f.AgentID), q) {
			continue
		}
		if title != "" && !slices.ContainsFunc(m.evidenceLocked(owner, f.ID), func(a api.EvidenceAnchor) bool {
			return strings.Contains(strings.ToLower(a.Title), title)
		}) {
			continue
		}
		if f.SupersededByID != "" && !sameStudioScope(f, m.facts[f.SupersededByID]) {
			f.SupersededByID = ""
		}
		out = append(out, contracts.StudioMemoryRecord{Memory: f, Salience: m.studioSalienceLocked(f.ID), EvidenceCount: len(m.evidenceLocked(owner, f.ID))})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ValidFrom.Equal(out[j].ValidFrom) {
			return out[i].ValidFrom.After(out[j].ValidFrom)
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	// The original session may have been archived or rewound after the
	// save. Resolve only this page's source references under current scope.
	for i := range out {
		m.checkStudioSourceLocked(&out[i].Memory)
	}
	return out, nil
}

func (m *Memory) checkStudioSourceLocked(f *harness.Memory) {
	if f.SourceSessionID == "" {
		return
	}
	source, err := m.find(f.Owner, f.SourceSessionID)
	if err != nil || f.SourceStart == 0 || contracts.CheckFactOrigin(*f, source.session, source.eventPage(f.SourceStart-1, 1)) != nil {
		f.SourceSessionID, f.SourceStart, f.SourceEnd = "", 0, 0
	}
}

// PutFactStudio stores or updates an owner-scoped memory item directly for Memory Studio.
func (m *Memory) PutFactStudio(ctx context.Context, f harness.Memory, salience int) (contracts.StudioMemoryRecord, error) {
	if err := f.Owner.Validate(); err != nil {
		return contracts.StudioMemoryRecord{}, err
	}
	normKind, err := normalizeStudioKind(f.Kind)
	if err != nil {
		return contracts.StudioMemoryRecord{}, err
	}
	if normKind == "" {
		normKind = harness.MemorySemantic
	}
	f.Kind = normKind
	if f.Scope == "" {
		if f.AgentID != "" {
			f.Scope = harness.AgentScoped
		} else {
			f.Scope = harness.UserGlobal
		}
	}
	if f.Fact == "" || strings.TrimSpace(f.Fact) == "" || !utf8.ValidString(f.Fact) || len(f.Fact) > 2048 {
		return contracts.StudioMemoryRecord{}, api.ErrInvalid
	}
	salience = max(1, min(salience, 10))
	now := time.Now().UTC()
	if f.ValidFrom.IsZero() {
		f.ValidFrom = now
	}
	if f.IngestedAt == nil {
		f.IngestedAt = &now
	}
	if f.ID == "" {
		f.ID = contracts.NewID()
	}
	if err := ctx.Err(); err != nil {
		return contracts.StudioMemoryRecord{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if f.DotID == "" {
		primary := m.sessions[m.primaries[f.Owner]]
		if primary == nil {
			return contracts.StudioMemoryRecord{}, contracts.ErrNotFound
		}
		f.DotID = primary.session.DotID
	}
	if err := contracts.ValidateFact(f); err != nil {
		return contracts.StudioMemoryRecord{}, err
	}
	if err := m.putFactLocked(f); err != nil {
		return contracts.StudioMemoryRecord{}, err
	}
	m.studioStateLocked().salience[f.ID] = salience
	return contracts.StudioMemoryRecord{Memory: f, Salience: salience}, nil
}

// DeleteFact drops the owner's fact and merged copies, fencing stable IDs
// against replay. Corrections retain their independently queryable history.
func (m *Memory) DeleteFact(ctx context.Context, owner api.Scope, id string) error {
	return m.deleteStudioFact(ctx, owner, id, false)
}

// DeleteCorrectedFact targets only an explicit predecessor, never its successor.
func (m *Memory) DeleteCorrectedFact(ctx context.Context, owner api.Scope, id string) error {
	return m.deleteStudioFact(ctx, owner, id, true)
}

func (m *Memory) deleteStudioFact(ctx context.Context, owner api.Scope, id string, history bool) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if !contracts.ValidID(id) {
		return api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.facts[id]
	if !ok || f.Owner != owner || (f.SupersededAt != nil) != history || history && (f.RetractionReason != "owner_correction" || f.SupersededByID == "") {
		return contracts.ErrNotFound
	}
	st := m.studioStateLocked()
	copies := make(map[string][]string)
	for _, other := range m.facts {
		if sameStudioScope(f, other) &&
			other.RetractionReason == "duplicate" && other.SupersededByID != "" {
			copies[other.SupersededByID] = append(copies[other.SupersededByID], other.ID)
		}
	}
	pending := []string{id}
	for len(pending) != 0 {
		next := pending[0]
		pending = pending[1:]
		if _, seen := st.forgotten[next]; seen {
			continue
		}
		delete(m.facts, next)
		delete(st.salience, next)
		delete(st.anchors, evidenceKey{owner, next})
		st.forgotten[next] = struct{}{}
		pending = append(pending, copies[next]...)
	}
	m.bumpMemoryGenerationLocked(owner)
	return nil
}

// MemoryGraphSnapshot returns owner-scoped knowledge graph entities and edges.
func (m *Memory) MemoryGraphSnapshot(ctx context.Context, owner api.Scope, query string, limit int) ([]contracts.MemoryGraphEntity, []contracts.MemoryGraphEdge, error) {
	if err := owner.Validate(); err != nil {
		return nil, nil, err
	}
	if limit <= 0 {
		limit = 64
	}
	limit = min(limit, 256)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	q := strings.ToLower(strings.TrimSpace(query))
	m.mu.RLock()
	entities, edges := m.deriveGraphLocked(owner)
	m.mu.RUnlock()

	if q != "" {
		matchedIDs := make(map[string]bool)
		for _, e := range entities {
			if strings.Contains(strings.ToLower(e.CanonicalName), q) || strings.Contains(strings.ToLower(e.Summary), q) || strings.Contains(strings.ToLower(e.EntityType), q) {
				matchedIDs[e.ID] = true
			}
		}
		selectedIDs := maps.Clone(matchedIDs)
		edges = slices.DeleteFunc(edges, func(e contracts.MemoryGraphEdge) bool {
			if matchedIDs[e.SourceEntityID] || matchedIDs[e.TargetEntityID] || strings.Contains(strings.ToLower(e.Fact), q) || strings.Contains(strings.ToLower(e.Relation), q) {
				selectedIDs[e.SourceEntityID] = true
				selectedIDs[e.TargetEntityID] = true
				return false
			}
			return true
		})
		entities = slices.DeleteFunc(entities, func(e contracts.MemoryGraphEntity) bool { return !selectedIDs[e.ID] })
	}
	entities = entities[:min(limit, len(entities))]
	visibleIDs := make(map[string]bool, len(entities))
	for _, e := range entities {
		visibleIDs[e.ID] = true
	}
	edges = slices.DeleteFunc(edges, func(e contracts.MemoryGraphEdge) bool {
		return !visibleIDs[e.SourceEntityID] || !visibleIDs[e.TargetEntityID]
	})
	return entities, edges[:min(limit*2, len(edges))], nil
}

func (m *Memory) deriveGraphLocked(owner api.Scope) ([]contracts.MemoryGraphEntity, []contracts.MemoryGraphEdge) {
	var facts []harness.Memory
	for _, f := range m.facts {
		if f.Owner != owner || f.SupersededAt != nil {
			continue
		}
		facts = append(facts, f)
	}
	if len(facts) == 0 {
		return []contracts.MemoryGraphEntity{}, []contracts.MemoryGraphEdge{}
	}
	sort.Slice(facts, func(i, j int) bool { return facts[i].ID < facts[j].ID })
	entitySeed := "entity|" + facts[0].DotID + "|"
	rootID := deterministicStudioUUID(entitySeed + "owner")
	entities := []contracts.MemoryGraphEntity{{
		ID:            rootID,
		CanonicalName: "Owner Profile",
		EntityType:    "PERSON",
		Summary:       "Personal preferences, active projects, and remembered facts.",
		Salience:      9,
		Scope:         harness.UserGlobal,
	}}
	seenKind := make(map[string]string)
	edges := make([]contracts.MemoryGraphEdge, 0, len(facts))
	for _, f := range facts {
		k := storedStudioKind(f.Kind)
		nodeKey := k + ":" + f.AgentID
		targetID, ok := seenKind[nodeKey]
		if !ok {
			name := "Semantic Memory"
			etype := "CONCEPT"
			if k == harness.MemoryProcedural {
				name = "Workflow Procedures"
				etype = "PREFERENCE"
			}
			if f.AgentID != "" {
				name += " (" + f.AgentID + ")"
			}
			targetID = deterministicStudioUUID(entitySeed + nodeKey)
			seenKind[nodeKey] = targetID
			entities = append(entities, contracts.MemoryGraphEntity{
				ID:            targetID,
				CanonicalName: name,
				EntityType:    etype,
				Summary:       "Derived from stored active memories.",
				Salience:      7,
				Scope:         f.Scope,
				AgentID:       f.AgentID,
			})
		}
		vf := f.ValidFrom
		if vf.IsZero() {
			vf = time.Now().UTC()
		}
		edges = append(edges, contracts.MemoryGraphEdge{
			ID:             deterministicStudioUUID("edge|" + f.ID),
			SourceEntityID: rootID,
			TargetEntityID: targetID,
			Relation:       strings.ToLower(k),
			Fact:           f.Fact,
			Weight:         float64(m.studioSalienceLocked(f.ID)),
			ValidFrom:      vf,
			ValidTo:        f.ValidTo,
		})
	}
	return entities, edges
}

// ConsolidateStudio retires duplicate facts within the same owner, scope, agent, and kind.
func (m *Memory) ConsolidateStudio(ctx context.Context, owner api.Scope) (int, error) {
	if err := owner.Validate(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	var owned []harness.Memory
	for _, f := range m.facts {
		if f.Owner != owner || f.SupersededAt != nil || f.ValidFrom.After(now) || (f.ValidTo != nil && !now.Before(*f.ValidTo)) {
			continue
		}
		owned = append(owned, f)
	}
	sort.Slice(owned, func(i, j int) bool {
		if !owned[i].ValidFrom.Equal(owned[j].ValidFrom) {
			return owned[i].ValidFrom.After(owned[j].ValidFrom)
		}
		a, b := owned[i].IngestedAt, owned[j].IngestedAt
		if a == nil || b == nil {
			if a != b {
				return a != nil
			}
		} else if !a.Equal(*b) {
			return a.After(*b)
		}
		return owned[i].ID > owned[j].ID
	})
	type factKey struct{ text, scope, agent, kind string }
	seen := make(map[factKey]string)
	consolidated := 0
	for _, f := range owned {
		text := studioDuplicateKey(f.Fact)
		if text == "" {
			continue
		}
		key := factKey{text: text, scope: f.Scope, agent: f.AgentID, kind: storedStudioKind(f.Kind)}
		if winner := seen[key]; winner != "" {
			current := m.facts[winner]
			if current.SourceSessionID == "" && f.SourceSessionID != "" {
				current.SourceSessionID, current.SourceStart, current.SourceEnd = f.SourceSessionID, f.SourceStart, f.SourceEnd
				m.facts[winner] = current
			}
			m.studioStateLocked().salience[winner] = max(m.studioSalienceLocked(winner), m.studioSalienceLocked(f.ID))
			m.mergeEvidenceLocked(owner, f.ID, winner)
			f.SupersededAt, f.SupersededByID, f.RetractionReason = &now, winner, "duplicate"
			m.facts[f.ID] = f
			consolidated++
			continue
		}
		seen[key] = f.ID
	}
	if consolidated > 0 {
		m.bumpMemoryGenerationLocked(owner)
	}
	return consolidated, nil
}
