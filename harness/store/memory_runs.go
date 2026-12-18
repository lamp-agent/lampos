package store

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

var _ RunStore = (*Memory)(nil)
var _ RunStore = (*Postgres)(nil)

func copyRun(r Run) Run {
	r.TaintState = r.TaintState.Clone()
	// Public records expose UTC timestamps. Keep the monotonic reading in
	// the internal lease used by ClaimRun, renewal and every write fence.
	r.LeaseExpiresAt = r.LeaseExpiresAt.UTC()
	if r.Status == RunQuarantined {
		// Return safe metadata to status readers. The source record retains
		// the original input and checkpoint without loading them into a replica.
		r.Input, r.Overrides, r.Checkpoint, r.Interaction = nil, nil, nil, nil
		return r
	}
	r.Interaction = r.interactionView()
	r.Input = bytes.Clone(r.Input)
	r.Checkpoint = bytes.Clone(r.Checkpoint)
	r.Overrides = bytes.Clone(r.Overrides)
	return r
}

func (m *Memory) streamLocked(r Run, e RunEvent) {
	h := m.sessions[r.SessionID]
	e.RunID = r.ID
	e.Seq = uint64(len(h.stream)) + 1
	e.Data = bytes.Clone(e.Data)
	h.stream = append(h.stream, e)
	m.missionMeter(r, e)
}

func (m *Memory) storeStatusLocked(r Run) Run {
	if terminalRun(r.Status) {
		r.Checkpoint = clearReplayState(r.Checkpoint)
		if j := m.mediaJobs[m.runs[r.ID].PendingRemoteJobID]; j != nil && j.state == "PENDING" {
			j.state = "CANCELED"
			j.PollToken = ""
		}
	}
	changed := m.runs[r.ID].Status != r.Status
	r.UpdatedAt = time.Now().UTC()
	m.runs[r.ID] = r
	m.streamLocked(r, runStatusEvent(r))
	if changed {
		r.recordTerminal(context.Background())
		m.captureRunWebhook(m.sessions[r.SessionID], r)
		m.swarmTransitionLocked(r)
	}
	return copyRun(r)
}

func (m *Memory) CreateRun(ctx context.Context, r Run) (Run, error) { return m.createRun(ctx, nil, r) }

func (m *Memory) CreateChildRun(ctx context.Context, s harness.Session, r Run) (Run, error) {
	if s.ParentSessionID == "" || s.SpawnedFromEventID == "" {
		return Run{}, api.ErrInvalid
	}
	var out Run
	err := m.withTaskAgent(ctx, s, func() error {
		var err error
		out, err = m.createRun(ctx, &s, r)
		return err
	})
	return out, err
}

func (m *Memory) createRun(ctx context.Context, child *harness.Session, input Run) (Run, error) {
	if !mayWorkFor(ctx, input.Owner) {
		return Run{}, api.ErrForbidden
	}
	r, err := newRun(input)
	if err != nil {
		return Run{}, err
	}
	// The memory projection intentionally omits the published revision.
	// Resolve it outside m.mu to preserve the registry-before-store lock order.
	var admissionVersion int
	if child == nil {
		s, err := m.Get(ctx, r.Owner, r.SessionID)
		if err != nil {
			return Run{}, err
		}
		admissionVersion = s.AgentVersion
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	var parent Run
	if child != nil {
		if err := child.Validate(); err != nil {
			return Run{}, err
		}
		if err := bindRunSession(&r, *child); err != nil {
			return Run{}, err
		}
		if claim, ok := parentRunFence(ctx); ok {
			if claim.Owner != child.Owner || claim.SessionID != child.ParentSessionID {
				return Run{}, ErrStaleLeaseFence
			}
			parent, err = m.leaseLocked(ctx, claim)
			if err != nil {
				return Run{}, err
			}
		}
	}
	r.ParentRunID = parent.ID
	if old, ok := m.runs[r.ID]; ok {
		s := m.sessions[old.SessionID].session
		if old.ParentRunID != r.ParentRunID || old.DelegationKind != r.DelegationKind || old.AllocatedTokenBudget != r.AllocatedTokenBudget || old.BotHopCount != r.BotHopCount || old.Owner != r.Owner || old.SessionID != r.SessionID || old.Mode != r.Mode || old.Origin != r.Origin || old.Kind != r.Kind || (r.DotID != "" && old.DotID != r.DotID) ||
			(r.ParentSessionID != "" && old.ParentSessionID != r.ParentSessionID) || (child != nil && (s.SpawnedFromEventID != child.SpawnedFromEventID || s.AgentID != child.AgentID || s.SpecialistVersion != child.SpecialistVersion || !bytes.Equal(canonicalJSON([]byte(s.DelegationCeiling)), canonicalJSON([]byte(child.DelegationCeiling))))) ||
			!bytes.Equal(canonicalJSON(old.Input), canonicalJSON(r.Input)) || !bytes.Equal(canonicalJSON(old.Overrides), canonicalJSON(r.Overrides)) {
			return Run{}, api.ErrConflict
		}
		if child != nil && api.IsSystemAgentID(child.AgentID) {
			ok, err := m.systemSourceVisibleLocked(child.Owner, child.ParentSessionID, child.SpawnedFromEventID)
			if err != nil {
				return Run{}, err
			}
			if !ok {
				return Run{}, ErrNotFound
			}
		}
		return copyRun(old), nil
	}
	if err := defcon.CheckWrite(); err != nil {
		return Run{}, err
	}
	if child != nil {
		r.inheritTaint(ctx, parent.TaintState)
		limits, err := childLimits(ctx)
		if err != nil {
			return Run{}, err
		}
		r.delegated, r.dispatchLimit = true, limits.workers
		if limits.workers > 0 {
			tenants, cluster := m.dispatchUsageLocked(ctx)
			load := dispatchLoad{tenant: tenants[r.Owner.TenantID], cluster: cluster}
			if !load.admit(r.Mode, limits) {
				return Run{}, api.ErrConflict
			}
		}
		if err := m.createTaskLocked(*child); err != nil {
			return Run{}, err
		}
		if parent.ID != "" && !time.Now().Before(parent.LeaseExpiresAt) {
			delete(m.sessions, child.ID)
			return Run{}, ErrStaleLeaseFence
		}
	} else {
		h, err := m.find(r.Owner, r.SessionID)
		if err != nil {
			return Run{}, err
		}
		if err := bindRunSession(&r, h.session); err != nil {
			return Run{}, err
		}
		r.AgentVersion = admissionVersion
		if err := m.admitTurnLocked(ctx, h, r, explicitQueue(ctx)); err != nil {
			return Run{}, err
		}
	}
	r.TraceParent, r.TraceState = telemetry.Serialize(ctx)
	r.CreatedAt = time.Now().UTC()
	if m.runs == nil {
		m.runs = make(map[string]Run)
	}
	m.addDescendantsLocked(parent.ID, 1)
	m.runOrder = append(m.runOrder, r.ID)
	updated := m.storeStatusLocked(r)
	if q, ok := m.sessions[r.SessionID].queueItems[r.ID]; ok {
		m.streamLocked(r, queueEvent(r, r.ID, q.Status))
	}
	return updated, nil
}

func (m *Memory) dispatchUsageLocked(ctx context.Context) (map[string]dispatchUsage, dispatchUsage) {
	tenants := make(map[string]dispatchUsage)
	var cluster dispatchUsage
	for _, r := range m.runs {
		if !r.delegated || (r.Status != RunRunning && r.Status != RunQueued) || !sameDispatchPool(ctx, r.Owner) {
			continue
		}
		t := tenants[r.Owner.TenantID]
		switch r.Status {
		case RunRunning:
			t.active++
			cluster.active++
		case RunQueued:
			if r.Mode == harness.Immediate {
				t.reserved++
				cluster.reserved++
			} else {
				t.waiting++
			}
		}
		tenants[r.Owner.TenantID] = t
	}
	return tenants, cluster
}

func (m *Memory) GetRun(ctx context.Context, o api.Scope, id string) (Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return Run{}, ErrNotFound
	}
	return copyRun(r), nil
}

func (m *Memory) ListRuns(ctx context.Context, o api.Scope, id string, limit int) ([]Run, error) {
	return m.listRuns(ctx, o, id, limit, "")
}

func (m *Memory) ListWaitingApprovals(ctx context.Context, o api.Scope, id string, limit int) ([]Run, error) {
	return m.listRuns(ctx, o, id, limit, RunWaitingApproval)
}

func (m *Memory) ListWaitingInputs(ctx context.Context, o api.Scope, id string, limit int) ([]Run, error) {
	return m.listRuns(ctx, o, id, limit, RunWaitingUserInput)
}

func (m *Memory) listRuns(ctx context.Context, o api.Scope, id string, limit int, status RunStatus) ([]Run, error) {
	if err := validPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return nil, ErrNotFound
	}
	out := make([]Run, 0, limit)
	for i := len(m.runOrder) - 1; i >= 0 && len(out) < limit; i-- {
		r := m.runs[m.runOrder[i]]
		if r.SessionID == id && (status == "" || r.Status == status) {
			out = append(out, copyRun(r))
		}
	}
	return out, nil
}

func (m *Memory) CancelRun(ctx context.Context, o api.Scope, id string) (Run, error) {
	return m.CancelTurn(ctx, o, id, false)
}

func (m *Memory) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*Run, error) {
	if err := validWorker(worker, ttl); err != nil {
		return nil, err
	}
	if defcon.Current() >= defcon.SafeReadonly {
		return nil, nil
	}
	limit, err := maxCrashTakeovers(ctx)
	if err != nil {
		return nil, err
	}
	limits, err := childLimits(ctx)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.expireSwarmsLocked(ctx, 32)
	now := time.Now()
	tenants, cluster := m.dispatchUsageLocked(ctx)
	level := defcon.Current()
	blockedSessions := make(map[string]bool)
	blockedParents := make(map[string]bool)
	for _, id := range m.claimOrderLocked(tenants) {
		r := m.runs[id]
		if !mayWorkFor(ctx, r.Owner) {
			continue
		}
		h := m.sessions[r.SessionID]
		if terminalRun(r.Status) || h.archived || m.currentTimelineLocked(r.SessionID) != "" || h.queueItems[r.ID].Status == "PENDING" {
			continue
		}
		// Reconcile an expired owner even under pressure. An unstarted
		// weave can wait without holding the session's interactive queue.
		if level >= defcon.ShedLuxury && r.Kind == KindMemoryWeave && r.Status != RunRunning {
			var maintenance struct {
				Consolidate bool `json:"consolidate_memory"`
			}
			if level >= defcon.CoreSurvival || json.Unmarshal(r.Input, &maintenance) != nil || !maintenance.Consolidate {
				continue
			}
		}
		blocked := blockedSessions[r.SessionID]
		blockedSessions[r.SessionID] = true
		if r.Mode == harness.Queued && r.ParentSessionID != "" && m.swarmMembers[r.ID] == nil {
			blocked = blocked || blockedParents[r.ParentSessionID]
			blockedParents[r.ParentSessionID] = true
		}
		eligible := r.Status == RunQueued || (r.Status == RunRunning && !r.LeaseExpiresAt.After(now)) ||
			((r.Status == RunWaitingTimer || r.Status == RunWaitingRemoteJob) && !r.WakeAt.IsZero() && !r.WakeAt.After(now))
		if r.dispatchLimit > 0 && r.Status != RunRunning {
			load := dispatchLoad{tenant: tenants[r.Owner.TenantID], cluster: cluster}
			blocked = blocked || !load.claim(r.Mode, r.dispatchLimit, limits)
		}
		if blocked || !eligible || futureCheckpoint(r.Checkpoint, r.Origin, r.Input) {
			continue
		}
		recovery := advanceClaim(&r, limit)
		r.LeaseOwner, r.LeaseExpiresAt, r.WakeAt = worker, now.Add(ttl), time.Time{}
		if r.Status == RunQuarantined {
			r.Checkpoint = clearReplayState(r.Checkpoint)
			r.LeaseOwner, r.LeaseExpiresAt = "", time.Time{}
		}
		r.UpdatedAt = now.UTC()
		m.runs[r.ID] = r
		status := runStatusEvent(r)
		if recovery != "" {
			m.streamLocked(r, RunEvent{Type: recovery, Data: status.Data})
		}
		m.streamLocked(r, status)
		m.swarmTransitionLocked(r)
		if r.Status == RunQuarantined {
			r.recordTerminal(ctx)
			m.captureRunWebhook(h, r)
			logQuarantined(ctx, r, tenantDigest(r.Owner.TenantID))
			m.endTurnLocked(h, r)
			return nil, nil
		}
		claimed := copyRun(r)
		if q, ok := h.queueItems[r.ID]; ok {
			if err := applyQueuedText(&claimed, q.Text); err != nil {
				return nil, err
			}
		}
		return &claimed, nil
	}
	return nil, nil
}

// An in-flight maintenance job still owns its session. Unclaimed maintenance
// yields to foreground runs, including work admitted later in the same room.
func (m *Memory) claimOrderLocked(tenants map[string]dispatchUsage) []string {
	var active, foreground, maintenance []string
	for _, id := range m.runOrder {
		r := m.runs[id]
		if terminalRun(r.Status) {
			continue
		}
		switch {
		case r.Status == RunRunning:
			active = append(active, id)
		case r.Kind != KindMemoryWeave:
			foreground = append(foreground, id)
		default:
			maintenance = append(maintenance, id)
		}
	}
	// Stable sorting preserves enqueue order for every parent and session.
	lessBusy := func(a, b string) int {
		return cmp.Compare(tenants[m.runs[a].Owner.TenantID].active, tenants[m.runs[b].Owner.TenantID].active)
	}
	if len(tenants) != 0 {
		slices.SortStableFunc(foreground, lessBusy)
		slices.SortStableFunc(maintenance, lessBusy)
	}
	return append(append(active, foreground...), maintenance...)
}

func (m *Memory) leaseLocked(ctx context.Context, claim Run) (Run, error) {
	if !mayWorkFor(ctx, claim.Owner) {
		return Run{}, ErrStaleLeaseFence
	}
	r, ok := m.runs[claim.ID]
	if !ok || m.currentTimelineLocked(r.SessionID) != "" || r.Status != RunRunning || r.LeaseOwner != claim.LeaseOwner || r.LeaseEpoch != claim.LeaseEpoch ||
		r.SessionID != claim.SessionID || r.Owner != claim.Owner || r.DotID != claim.DotID || !time.Now().Before(r.LeaseExpiresAt) {
		return Run{}, ErrStaleLeaseFence
	}
	return r, nil
}

func (m *Memory) CheckRunLease(ctx context.Context, claim Run) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := m.leaseLocked(ctx, claim)
	return err
}

func (m *Memory) MarkPersonalComputerUsed(ctx context.Context, claim Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if !r.PersonalComputerUsed {
		r.PersonalComputerUsed = true
		r.UpdatedAt = time.Now().UTC()
		m.runs[r.ID] = r
	}
	return nil
}

func (m *Memory) RenewRunLease(ctx context.Context, claim Run, ttl time.Duration) error {
	if err := validWorker(claim.LeaseOwner, ttl); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	now := time.Now()
	r.UpdatedAt = now.UTC()
	r.LeaseExpiresAt = now.Add(ttl)
	m.runs[r.ID] = r
	return nil
}

func (m *Memory) ReleaseRunLease(ctx context.Context, claim Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	r.Status, r.LeaseOwner, r.LeaseExpiresAt = RunQueued, "", time.Time{}
	m.storeStatusLocked(r)
	return nil
}

func (m *Memory) CommitRunStep(ctx context.Context, claim Run, step RunStep) (Run, error) {
	if err := validStep(step); err != nil {
		return Run{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return Run{}, err
	}
	h := m.sessions[r.SessionID]
	if step.ExpectedLineageRevision != nil && h.session.LineageRevision != *step.ExpectedLineageRevision {
		return Run{}, api.ErrConflict
	}
	if r.CheckpointStep != claim.CheckpointStep || ((len(step.Events) > 0 || step.WorkspaceCheckpoint != nil || step.InboxItem != nil) && h.session.LastSeq != step.ExpectedHead) {
		return Run{}, api.ErrConflict
	}
	if err := r.checkPrivateStep(step); err != nil {
		return Run{}, err
	}
	var item api.ProactiveInboxItem
	if step.InboxItem != nil {
		item, err = prepareInboxItem(r, h.session, step)
		if err != nil {
			return Run{}, err
		}
	}
	if j := step.PendingMediaJob; j != nil {
		if !validMediaJob(*j, r, step) {
			return Run{}, api.ErrInvalid
		}
		if m.mediaJobs[j.Operation] != nil {
			return Run{}, api.ErrConflict
		}
	}
	if step.Plan != nil {
		if err := validatePlanRevision(r, step.Plan, len(m.plans[r.ID])); err != nil {
			return Run{}, err
		}
	}
	// A batch may fail after an earlier event was accepted. Restore its exact
	// head, summary and ID entries before the shared lock becomes visible.
	before := *h
	rollback := func() {
		for _, e := range h.events[len(before.events):] {
			delete(m.byEvent, e.ID)
		}
		*h = before
	}
	for _, raw := range step.Events {
		e, err := bindRunEvent(r, raw)
		if err == nil {
			beforeAppend := h.session.LastSeq
			var stored harness.SessionEvent
			stored, err = m.appendEventLocked(e, beforeAppend)
			if err == nil && stored.Seq > beforeAppend {
				err = r.addCachedTokens(stored.CachedPromptTokens)
			}
		}
		if err != nil {
			rollback()
			return Run{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		rollback()
		return Run{}, err
	}
	if !time.Now().Before(r.LeaseExpiresAt) {
		rollback()
		return Run{}, ErrStaleLeaseFence
	}
	var prepared *rewind.Checkpoint
	if cp := step.WorkspaceCheckpoint; cp != nil {
		cpCopy := *cp
		if err := validateRunWorkspaceCheckpoint(r, step, h.session.ActiveHead()); err != nil {
			rollback()
			return Run{}, err
		}
		if err := m.prepareWorkspaceCheckpointLocked(r.Owner, &cpCopy); err != nil {
			rollback()
			return Run{}, err
		}
		prepared = &cpCopy
	}
	if err := m.recordSwarmOutputLocked(r, step); err != nil {
		rollback()
		return Run{}, err
	}
	if step.DelegatedSummaryChars != 0 || step.DelegatedDetailBytes != 0 {
		r.ReturnedSummaryChars = step.DelegatedSummaryChars
		r.OffloadedArtifactBytes = step.DelegatedDetailBytes
	}
	if step.SwarmSummary != "" || step.SwarmDetailURI != "" {
		r.ReturnedSummaryChars = int64(utf8.RuneCountInString(step.SwarmSummary))
		r.OffloadedArtifactBytes = step.SwarmDetailBytes
	}
	if prepared != nil {
		m.putWorkspaceCheckpointLocked(*prepared)
	}
	if step.InboxItem != nil {
		m.putInboxLocked(r.Owner, item)
	}
	if step.Plan != nil {
		if m.plans == nil {
			m.plans = make(map[string][]plan.Ledger)
		}
		m.plans[r.ID] = append(m.plans[r.ID], copyPlan(step.Plan))
		h.planAnchors = append(h.planAnchors, planAnchor{h.session.ActiveHead(), r.ID, step.Plan.Revision})
	}
	for _, e := range step.planEvents(h.session.ActiveHead()) {
		m.streamLocked(r, e)
	}
	if j := step.PendingMediaJob; j != nil {
		if m.mediaJobs == nil {
			m.mediaJobs = map[string]*memoryMediaJob{}
		}
		parked := *j
		now := time.Now()
		parked.CreatedAt = now.UTC()
		m.mediaJobs[j.Operation] = &memoryMediaJob{MediaJob: parked, state: "PENDING", due: now}
	}
	r.Status, r.PendingRemoteJobID, r.WakeAt, r.LastError = step.Status, step.PendingRemoteJobID, step.WakeAt, step.LastError
	r.Checkpoint = bytes.Clone(step.Checkpoint)
	r.projectCheckpoint()
	r.CheckpointStep++
	if r.Status != RunRunning {
		r.LeaseOwner, r.LeaseExpiresAt = "", time.Time{}
	}
	updated := m.storeStatusLocked(r)
	if terminalRun(r.Status) {
		m.endTurnLocked(h, r)
	}
	return updated, nil
}

func (m *Memory) AppendRunEvent(ctx context.Context, claim Run, ev RunEvent) error {
	return m.AppendRunEvents(ctx, claim, []RunEvent{ev})
}

func (m *Memory) AppendRunEvents(ctx context.Context, claim Run, events []RunEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validRunEvents(events); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	for _, ev := range events {
		m.streamLocked(r, ev)
	}
	return nil
}

func (m *Memory) ListRunEvents(ctx context.Context, o api.Scope, id string, after uint64, limit int) ([]RunEvent, error) {
	if err := validPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return nil, ErrNotFound
	}
	out := make([]RunEvent, 0, limit)
	if after >= uint64(len(h.stream)) {
		return out, nil
	}
	for _, e := range h.stream[after:] {
		e.Data = bytes.Clone(e.Data)
		out = append(out, e)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}
