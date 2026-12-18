package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

const maxStudioCoreBytes = 4096

type MemoryCoreBlock struct {
	Scope      string `json:"scope"`
	AgentID    string `json:"agent_id"`
	Content    string `json:"content"`
	Version    int    `json:"version"`
	TokenCount int    `json:"token_count"`
}

type MemoryGraphEntity struct {
	ID            string  `json:"id"`
	CanonicalName string  `json:"canonical_name"`
	EntityType    string  `json:"entity_type"`
	Summary       string  `json:"summary"`
	Salience      float64 `json:"salience"`
	Scope         string  `json:"scope"`
	AgentID       string  `json:"agent_id,omitempty"`
}

type MemoryGraphEdge struct {
	ID             string     `json:"id"`
	SourceEntityID string     `json:"source_entity_id"`
	TargetEntityID string     `json:"target_entity_id"`
	Relation       string     `json:"relation"`
	Fact           string     `json:"fact"`
	Weight         float64    `json:"weight"`
	ValidFrom      time.Time  `json:"valid_from"`
	ValidTo        *time.Time `json:"valid_to,omitempty"`
}

type coreBlockKey struct {
	owner   api.Scope
	agentID string
}

type memoryStudioState struct {
	cores     map[coreBlockKey]MemoryCoreBlock
	salience  map[string]int
	forgotten map[string]struct{}
	anchors   map[evidenceKey][]api.EvidenceAnchor
}

func (m *Memory) studioStateLocked() *memoryStudioState {
	if m.studio == nil {
		m.studio = &memoryStudioState{
			cores:     make(map[coreBlockKey]MemoryCoreBlock),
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
func (m *Memory) ReadMemoryCore(ctx context.Context, owner api.Scope, agentID string) (MemoryCoreBlock, error) {
	if err := owner.Validate(); err != nil {
		return MemoryCoreBlock{}, err
	}
	if agentID != "" && !api.ValidAgentID(agentID) {
		return MemoryCoreBlock{}, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return MemoryCoreBlock{}, err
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
	return MemoryCoreBlock{
		Scope:      scope,
		AgentID:    agentID,
		Content:    "",
		Version:    0,
		TokenCount: 0,
	}, nil
}

// WriteMemoryCore atomically saves the owner's core block. An expected version of zero requires a new block.
func (m *Memory) WriteMemoryCore(ctx context.Context, owner api.Scope, agentID string, expectedVersion *int, content string) (MemoryCoreBlock, error) {
	if err := owner.Validate(); err != nil {
		return MemoryCoreBlock{}, err
	}
	if agentID != "" && !api.ValidAgentID(agentID) {
		return MemoryCoreBlock{}, api.ErrInvalid
	}
	if (expectedVersion != nil && *expectedVersion < 0) || !utf8.ValidString(content) || len(content) < 1 || len(content) > maxStudioCoreBytes {
		return MemoryCoreBlock{}, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return MemoryCoreBlock{}, err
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
		return MemoryCoreBlock{}, api.ErrConflict
	}
	updated := MemoryCoreBlock{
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

// StudioMemoryRecord pairs an active memory fact with its salience score.
type StudioMemoryRecord struct {
	harness.Memory
	Salience      int `json:"salience"`
	EvidenceCount int `json:"evidence_count,omitempty"`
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
func (m *Memory) ListFacts(ctx context.Context, owner api.Scope, query, kind string, limit int) ([]StudioMemoryRecord, error) {
	return m.ListFactsRange(ctx, owner, query, kind, limit, false, nil)
}

// ListFactsRange includes superseded records only on explicit request.
// Forgotten records are removed from facts and fenced against re-insertion.
func (m *Memory) ListFactsRange(ctx context.Context, owner api.Scope, query, kind string, limit int, history bool, window *harness.MemoryRange) ([]StudioMemoryRecord, error) {
	if !window.Valid() {
		return nil, api.ErrInvalid
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	normKind, err := normalizeStudioKind(kind)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, 100)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimSpace(query))
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]StudioMemoryRecord, 0)
	for _, f := range m.facts {
		if f.Owner != owner || (!history && f.SupersededAt != nil) || !matchMemoryTime(f, window) {
			continue
		}
		f.Kind = storedStudioKind(f.Kind)
		if normKind != "" && f.Kind != normKind {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(f.Fact), q) && !strings.Contains(strings.ToLower(f.AgentID), q) {
			continue
		}
		out = append(out, StudioMemoryRecord{Memory: f, Salience: m.studioSalienceLocked(f.ID), EvidenceCount: len(m.evidenceLocked(owner, f.ID))})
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
	return out, nil
}

// PutFactStudio stores or updates an owner-scoped memory item directly for Memory Studio.
func (m *Memory) PutFactStudio(ctx context.Context, f harness.Memory, salience int) (StudioMemoryRecord, error) {
	if err := f.Owner.Validate(); err != nil {
		return StudioMemoryRecord{}, err
	}
	normKind, err := normalizeStudioKind(f.Kind)
	if err != nil {
		return StudioMemoryRecord{}, err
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
		return StudioMemoryRecord{}, api.ErrInvalid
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
		f.ID = newID()
	}
	if err := ctx.Err(); err != nil {
		return StudioMemoryRecord{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if f.DotID == "" {
		primary := m.sessions[m.primaries[f.Owner]]
		if primary == nil {
			return StudioMemoryRecord{}, ErrNotFound
		}
		f.DotID = primary.session.DotID
	}
	if err := validateFact(f); err != nil {
		return StudioMemoryRecord{}, err
	}
	if err := m.putFactLocked(f); err != nil {
		return StudioMemoryRecord{}, err
	}
	m.studioStateLocked().salience[f.ID] = salience
	return StudioMemoryRecord{Memory: f, Salience: salience}, nil
}

// DeleteFact drops the owner's fact and merged copies, fencing stable IDs
// against replay. Corrections retain their independently queryable history.
func (m *Memory) DeleteFact(ctx context.Context, owner api.Scope, id string) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if !validID(id) {
		return api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.facts[id]
	if !ok || f.Owner != owner || f.SupersededAt != nil {
		return ErrNotFound
	}
	st := m.studioStateLocked()
	copies := make(map[string][]string)
	for _, other := range m.facts {
		if other.Owner == owner && other.DotID == f.DotID && other.Scope == f.Scope && other.AgentID == f.AgentID &&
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
func (m *Memory) MemoryGraphSnapshot(ctx context.Context, owner api.Scope, query string, limit int) ([]MemoryGraphEntity, []MemoryGraphEdge, error) {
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
		edges = slices.DeleteFunc(edges, func(e MemoryGraphEdge) bool {
			if matchedIDs[e.SourceEntityID] || matchedIDs[e.TargetEntityID] || strings.Contains(strings.ToLower(e.Fact), q) || strings.Contains(strings.ToLower(e.Relation), q) {
				selectedIDs[e.SourceEntityID] = true
				selectedIDs[e.TargetEntityID] = true
				return false
			}
			return true
		})
		entities = slices.DeleteFunc(entities, func(e MemoryGraphEntity) bool { return !selectedIDs[e.ID] })
	}
	entities = entities[:min(limit, len(entities))]
	visibleIDs := make(map[string]bool, len(entities))
	for _, e := range entities {
		visibleIDs[e.ID] = true
	}
	edges = slices.DeleteFunc(edges, func(e MemoryGraphEdge) bool {
		return !visibleIDs[e.SourceEntityID] || !visibleIDs[e.TargetEntityID]
	})
	return entities, edges[:min(limit*2, len(edges))], nil
}

func (m *Memory) deriveGraphLocked(owner api.Scope) ([]MemoryGraphEntity, []MemoryGraphEdge) {
	var facts []harness.Memory
	for _, f := range m.facts {
		if f.Owner != owner || f.SupersededAt != nil {
			continue
		}
		facts = append(facts, f)
	}
	if len(facts) == 0 {
		return []MemoryGraphEntity{}, []MemoryGraphEdge{}
	}
	sort.Slice(facts, func(i, j int) bool { return facts[i].ID < facts[j].ID })
	entitySeed := "entity|" + facts[0].DotID + "|"
	rootID := deterministicStudioUUID(entitySeed + "owner")
	entities := []MemoryGraphEntity{{
		ID:            rootID,
		CanonicalName: "Owner Profile",
		EntityType:    "PERSON",
		Summary:       "Personal preferences, active projects, and remembered facts.",
		Salience:      9,
		Scope:         harness.UserGlobal,
	}}
	seenKind := make(map[string]string)
	edges := make([]MemoryGraphEdge, 0, len(facts))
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
			entities = append(entities, MemoryGraphEntity{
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
		edges = append(edges, MemoryGraphEdge{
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
		text := strings.Join(strings.Fields(strings.ToLower(f.Fact)), " ")
		if strings.HasSuffix(text, "。") {
			text = strings.TrimSuffix(text, "。")
		} else {
			text = strings.TrimSuffix(text, ".")
		}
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

// MarshalCoreSlotsJSON serializes structured slots into canonical compact UTF-8 JSON for core storage.
func MarshalCoreSlotsJSON(slots any) (string, error) {
	raw, err := json.Marshal(slots)
	if err != nil {
		return "", err
	}
	if len(raw) > maxStudioCoreBytes {
		return "", api.ErrInvalid
	}
	return string(raw), nil
}
