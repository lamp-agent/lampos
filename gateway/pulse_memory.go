package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/robfig/cron/v3"
)

type memTriggerOwner struct {
	owner              api.Scope
	actorID, actorType string
}

type memTriggerKey struct {
	owner memTriggerOwner
	id    string
}

type memTriggerOperation struct {
	owner                           memTriggerOwner
	sessionID, agentID, operationID string
}

type memTriggerCreation struct {
	id   string
	hash [sha256.Size]byte
}

// memPulseControl keeps trigger configuration in the development process.
type memPulseControl struct {
	repo       store.Repository
	mu         sync.RWMutex
	triggers   map[memTriggerKey]pulse.Trigger
	operations map[memTriggerOperation]memTriggerCreation
}

func newMemPulseControl(repo store.Repository) *memPulseControl {
	return &memPulseControl{
		repo:       repo,
		triggers:   make(map[memTriggerKey]pulse.Trigger),
		operations: make(map[memTriggerOperation]memTriggerCreation),
	}
}

func memoryTriggerOwner(ctx context.Context, c pulse.Caller) (memTriggerOwner, error) {
	if err := ctx.Err(); err != nil {
		return memTriggerOwner{}, err
	}
	if c.Owner.Validate() != nil || c.Fence != nil {
		return memTriggerOwner{}, api.ErrForbidden
	}
	if !strings.HasPrefix(c.Owner.TenantID, "app.") {
		if (c.ActorID != "" && c.ActorID != c.Owner.UserID) || (c.ActorType != "" && c.ActorType != "HUMAN") {
			return memTriggerOwner{}, api.ErrForbidden
		}
		c.ActorID, c.ActorType = c.Owner.UserID, "HUMAN"
	}
	if !api.ValidExternalID(c.ActorID) || (c.ActorType != "HUMAN" && c.ActorType != "AGENT" && c.ActorType != "SYSTEM") {
		return memTriggerOwner{}, api.ErrForbidden
	}
	return memTriggerOwner{owner: c.Owner, actorID: c.ActorID, actorType: c.ActorType}, nil
}

func (m *memPulseControl) authorize(ctx context.Context, owner memTriggerOwner, spec pulse.Spec) error {
	room, err := m.repo.Get(ctx, owner.owner, spec.SessionID)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, registry.ErrNotFound) {
		return pulse.ErrNotFound
	}
	if err != nil {
		return err
	}
	if room.Owner != owner.owner || room.ID != spec.SessionID || room.AgentID != spec.AgentID {
		return pulse.ErrNotFound
	}
	ctx = api.WithInitiatingParticipant(ctx, api.Participant{ActorID: owner.actorID, ActorType: owner.actorType})
	return store.AuthorizeSessionParticipant(ctx, m.repo, room)
}

func normalizeMemoryTrigger(spec *pulse.Spec, now time.Time) (*time.Time, error) {
	if !api.ValidAgentID(spec.AgentID) || !validCallID(spec.SessionID) || strings.TrimSpace(spec.Instruction) == "" || len(spec.Instruction) > 8192 ||
		(spec.OperationID != "" && !api.ValidExternalID(spec.OperationID)) {
		return nil, api.ErrInvalid
	}
	if spec.HMACSecretRef != "" || spec.Snapshot != nil {
		return nil, api.ErrForbidden
	}
	if (spec.Kind != pulse.Cron && (spec.Cron != "" || spec.Timezone != "" || spec.MisfirePolicy != "" || spec.MaxCatchupSeconds != 0)) ||
		(spec.Kind != pulse.OneShot && spec.FireAt != nil) ||
		(spec.Kind != pulse.EventStream && (spec.CoalesceWindowMS != 0 || spec.MaxBatchSize != 0)) {
		return nil, api.ErrInvalid
	}
	switch spec.ContextMode {
	case "", pulse.ContextIsolated:
		spec.ContextMode = ""
	case pulse.ContextSessionMemory:
		if spec.Kind != pulse.EventStream {
			return nil, api.ErrInvalid
		}
	default:
		return nil, api.ErrInvalid
	}
	switch spec.Kind {
	case pulse.Cron:
		if spec.Timezone == "" {
			spec.Timezone = "UTC"
		}
		if spec.MisfirePolicy == "" {
			spec.MisfirePolicy = pulse.FireOnceNow
		}
		if spec.MaxCatchupSeconds == 0 {
			spec.MaxCatchupSeconds = 3600
		}
		if (spec.MisfirePolicy != pulse.FireOnceNow && spec.MisfirePolicy != pulse.SkipMissed) ||
			spec.MaxCatchupSeconds < 1 || spec.MaxCatchupSeconds > 2678400 ||
			spec.Timezone == "Local" || len(strings.Fields(spec.Cron)) != 5 || strings.Contains(spec.Cron, "=") {
			return nil, api.ErrInvalid
		}
		if _, err := time.LoadLocation(spec.Timezone); err != nil {
			return nil, api.ErrInvalid
		}
		schedule, err := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse("CRON_TZ=" + spec.Timezone + " " + spec.Cron)
		if err != nil {
			return nil, api.ErrInvalid
		}
		next := schedule.Next(now).UTC()
		if next.IsZero() {
			return nil, api.ErrInvalid
		}
		return &next, nil
	case pulse.OneShot:
		if spec.FireAt == nil {
			return nil, api.ErrInvalid
		}
		fire := spec.FireAt.UTC().Truncate(time.Microsecond)
		spec.FireAt = &fire
		return &fire, nil
	case pulse.EventStream:
		if spec.CoalesceWindowMS == 0 {
			spec.CoalesceWindowMS = 30000
		}
		if spec.MaxBatchSize == 0 {
			spec.MaxBatchSize = 10
		}
		if spec.CoalesceWindowMS < 1 || spec.CoalesceWindowMS > 86400000 || spec.MaxBatchSize < 1 || spec.MaxBatchSize > 32 {
			return nil, api.ErrInvalid
		}
		return nil, nil
	default:
		return nil, api.ErrInvalid
	}
}

func cloneMemoryTrigger(row pulse.Trigger) pulse.Trigger {
	if row.FireAt != nil {
		t := *row.FireAt
		row.FireAt = &t
	}
	if row.NextFireAt != nil {
		t := *row.NextFireAt
		row.NextFireAt = &t
	}
	return row
}

func (m *memPulseControl) Create(ctx context.Context, c pulse.Caller, spec pulse.Spec) (pulse.Trigger, error) {
	owner, err := memoryTriggerOwner(ctx, c)
	if err != nil {
		return pulse.Trigger{}, err
	}
	now := time.Now().UTC()
	next, err := normalizeMemoryTrigger(&spec, now)
	if err != nil {
		return pulse.Trigger{}, err
	}
	if err := m.authorize(ctx, owner, spec); err != nil {
		return pulse.Trigger{}, err
	}
	row := pulse.Trigger{Spec: spec, ID: newUUID(), Status: "ACTIVE", Revision: 1, NextFireAt: next, CreatedAt: now, UpdatedAt: now}
	m.mu.Lock()
	defer m.mu.Unlock()
	operation := memTriggerOperation{owner: owner, sessionID: spec.SessionID, agentID: spec.AgentID, operationID: spec.OperationID}
	var hash [sha256.Size]byte
	if spec.OperationID != "" {
		data, err := json.Marshal(spec)
		if err != nil {
			return pulse.Trigger{}, api.ErrInvalid
		}
		hash = sha256.Sum256(data)
		if prior, ok := m.operations[operation]; ok {
			if prior.hash != hash {
				return pulse.Trigger{}, api.ErrConflict
			}
			return cloneMemoryTrigger(m.triggers[memTriggerKey{owner: owner, id: prior.id}]), nil
		}
	}
	if spec.FireAt != nil && !spec.FireAt.After(now) {
		return pulse.Trigger{}, api.ErrInvalid
	}
	if spec.OperationID != "" {
		m.operations[operation] = memTriggerCreation{id: row.ID, hash: hash}
	}
	m.triggers[memTriggerKey{owner: owner, id: row.ID}] = row
	return cloneMemoryTrigger(row), nil
}

func (m *memPulseControl) lookup(ctx context.Context, key memTriggerKey) (pulse.Trigger, error) {
	if !validCallID(key.id) {
		return pulse.Trigger{}, api.ErrInvalid
	}
	row, ok := m.triggers[key]
	if !ok {
		return pulse.Trigger{}, pulse.ErrNotFound
	}
	return row, m.authorize(ctx, key.owner, row.Spec)
}

func (m *memPulseControl) Get(ctx context.Context, c pulse.Caller, id string) (pulse.Trigger, error) {
	owner, err := memoryTriggerOwner(ctx, c)
	if err != nil {
		return pulse.Trigger{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	row, err := m.lookup(ctx, memTriggerKey{owner: owner, id: id})
	return cloneMemoryTrigger(row), err
}

func (m *memPulseControl) List(ctx context.Context, c pulse.Caller, f pulse.Filter) ([]pulse.Trigger, error) {
	owner, err := memoryTriggerOwner(ctx, c)
	if err != nil {
		return nil, err
	}
	if (f.SessionID != "" && !validCallID(f.SessionID)) || (f.AgentID != "" && !api.ValidAgentID(f.AgentID)) ||
		(f.After != "" && !validCallID(f.After)) || f.Limit < 0 || f.Limit > 200 {
		return nil, api.ErrInvalid
	}
	if f.Limit == 0 {
		f.Limit = 50
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]pulse.Trigger, 0)
	for k, row := range m.triggers {
		if k.owner != owner || row.Status == "CANCELED" || k.id <= f.After ||
			(f.SessionID != "" && row.SessionID != f.SessionID) || (f.AgentID != "" && row.AgentID != f.AgentID) ||
			(f.Kind != "" && row.Kind != f.Kind) {
			continue
		}
		err := m.authorize(ctx, owner, row.Spec)
		if errors.Is(err, pulse.ErrNotFound) || errors.Is(err, api.ErrForbidden) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, cloneMemoryTrigger(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out[:min(len(out), f.Limit)], nil
}

func (m *memPulseControl) Update(ctx context.Context, c pulse.Caller, id string, revision int64, spec pulse.Spec) (pulse.Trigger, error) {
	owner, err := memoryTriggerOwner(ctx, c)
	if err != nil {
		return pulse.Trigger{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := memTriggerKey{owner: owner, id: id}
	row, err := m.lookup(ctx, key)
	if err != nil {
		return pulse.Trigger{}, err
	}
	if row.Revision != revision {
		return pulse.Trigger{}, pulse.ErrRevisionConflict
	}
	if row.Status != "ACTIVE" || spec.SessionID != row.SessionID || spec.AgentID != row.AgentID || spec.Kind != row.Kind ||
		(spec.OperationID != "" && spec.OperationID != row.OperationID) {
		return pulse.Trigger{}, api.ErrConflict
	}
	spec.OperationID = row.OperationID
	now := time.Now().UTC()
	next, err := normalizeMemoryTrigger(&spec, now)
	if err != nil {
		return pulse.Trigger{}, err
	}
	if spec.FireAt != nil && !spec.FireAt.After(now) {
		return pulse.Trigger{}, api.ErrInvalid
	}
	row.Spec = spec
	row.Revision++
	row.NextFireAt = next
	row.UpdatedAt = now
	m.triggers[key] = row
	return cloneMemoryTrigger(row), nil
}

func (m *memPulseControl) Cancel(ctx context.Context, c pulse.Caller, id string, revision int64) error {
	owner, err := memoryTriggerOwner(ctx, c)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := memTriggerKey{owner: owner, id: id}
	row, err := m.lookup(ctx, key)
	if err != nil {
		return err
	}
	if row.Status == "CANCELED" && row.Revision == revision+1 {
		return nil
	}
	if row.Revision != revision {
		return pulse.ErrRevisionConflict
	}
	if row.Status != "ACTIVE" {
		return api.ErrConflict
	}
	row.Status = "CANCELED"
	row.Revision++
	row.NextFireAt = nil
	row.UpdatedAt = time.Now().UTC()
	m.triggers[key] = row
	return nil
}

func (*memPulseControl) Ingest(context.Context, pulse.Caller, string, []byte, string) (pulse.Receipt, error) {
	return pulse.Receipt{}, api.ErrUnavailable
}
