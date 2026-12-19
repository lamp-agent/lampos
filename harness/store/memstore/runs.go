package memstore

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

var _ contracts.RunStore = (*Memory)(nil)

func copyRun(r contracts.Run) contracts.Run {
	r.TaintState = r.TaintState.Clone()
	// Public records expose UTC timestamps. Keep the monotonic reading in
	// the internal lease used by ClaimRun, renewal and every write fence.
	r.LeaseExpiresAt = r.LeaseExpiresAt.UTC()
	if r.Status == contracts.RunQuarantined {
		// Return safe metadata to status readers. The source record retains
		// the original input and checkpoint without loading them into a replica.
		r.Input, r.Overrides, r.Checkpoint, r.Interaction = nil, nil, nil, nil
		return r
	}
	r.Interaction = r.InteractionView()
	r.Input = bytes.Clone(r.Input)
	r.Checkpoint = bytes.Clone(r.Checkpoint)
	r.Overrides = bytes.Clone(r.Overrides)
	return r
}

func (m *Memory) streamLocked(r contracts.Run, e contracts.RunEvent) {
	h := m.sessions[r.SessionID]
	e.RunID = r.ID
	e.Seq = uint64(len(h.stream)) + 1
	e.Data = bytes.Clone(e.Data)
	h.stream = append(h.stream, e)
	m.missionMeter(r, e)
}

func (m *Memory) storeStatusLocked(r contracts.Run) contracts.Run {
	if contracts.TerminalRun(r.Status) {
		r.Checkpoint = contracts.ClearReplayState(r.Checkpoint)
		if j := m.mediaJobs[m.runs[r.ID].PendingRemoteJobID]; j != nil && j.state == "PENDING" {
			j.state = "CANCELED"
			j.PollToken = ""
		}
	}
	changed := m.runs[r.ID].Status != r.Status
	r.UpdatedAt = time.Now().UTC()
	m.runs[r.ID] = r
	m.streamLocked(r, contracts.RunStatusEvent(r))
	if changed {
		recordTerminal(context.Background(), r)
		m.captureRunWebhook(m.sessions[r.SessionID], r)
		m.swarmTransitionLocked(r)
	}
	return copyRun(r)
}

func (m *Memory) CreateRun(ctx context.Context, r contracts.Run) (contracts.Run, error) {
	return m.createRun(ctx, nil, r)
}

func (m *Memory) CreateChildRun(ctx context.Context, s harness.Session, r contracts.Run) (contracts.Run, error) {
	if s.ParentSessionID == "" || s.SpawnedFromEventID == "" {
		return contracts.Run{}, api.ErrInvalid
	}
	var out contracts.Run
	err := m.withTaskAgent(ctx, s, func() error {
		var err error
		out, err = m.createRun(ctx, &s, r)
		return err
	})
	return out, err
}

func (m *Memory) createRun(ctx context.Context, child *harness.Session, input contracts.Run) (contracts.Run, error) {
	if !contracts.MayWorkFor(ctx, input.Owner) {
		return contracts.Run{}, api.ErrForbidden
	}
	r, err := contracts.NewRun(input)
	if err != nil {
		return contracts.Run{}, err
	}
	// The memory projection intentionally omits the published revision.
	// Resolve it outside m.mu to preserve the registry-before-store lock order.
	var admissionVersion int
	if child == nil {
		s, err := m.Get(ctx, r.Owner, r.SessionID)
		if err != nil {
			return contracts.Run{}, err
		}
		admissionVersion = s.AgentVersion
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.Run{}, err
	}
	var parent contracts.Run
	if child != nil {
		if err := child.Validate(); err != nil {
			return contracts.Run{}, err
		}
		if err := contracts.BindRunSession(&r, *child); err != nil {
			return contracts.Run{}, err
		}
		if claim, ok := contracts.ParentRunFence(ctx); ok {
			if claim.Owner != child.Owner || claim.SessionID != child.ParentSessionID {
				return contracts.Run{}, contracts.ErrStaleLeaseFence
			}
			parent, err = m.leaseLocked(ctx, claim)
			if err != nil {
				return contracts.Run{}, err
			}
		}
	}
	r.ParentRunID = parent.ID
	if old, ok := m.runs[r.ID]; ok {
		s := m.sessions[old.SessionID].session
		if old.ParentRunID != r.ParentRunID || old.DelegationKind != r.DelegationKind || old.AllocatedTokenBudget != r.AllocatedTokenBudget || old.BotHopCount != r.BotHopCount || old.Owner != r.Owner || old.SessionID != r.SessionID || old.Mode != r.Mode || old.Origin != r.Origin || old.Kind != r.Kind || (r.DotID != "" && old.DotID != r.DotID) ||
			(r.ParentSessionID != "" && old.ParentSessionID != r.ParentSessionID) || (child != nil && (s.SpawnedFromEventID != child.SpawnedFromEventID || s.AgentID != child.AgentID || s.SpecialistVersion != child.SpecialistVersion || !bytes.Equal(contracts.CanonicalJSON([]byte(s.DelegationCeiling)), contracts.CanonicalJSON([]byte(child.DelegationCeiling))))) ||
			!bytes.Equal(contracts.CanonicalJSON(old.Input), contracts.CanonicalJSON(r.Input)) || !bytes.Equal(contracts.CanonicalJSON(old.Overrides), contracts.CanonicalJSON(r.Overrides)) {
			return contracts.Run{}, api.ErrConflict
		}
		if child != nil && api.IsSystemAgentID(child.AgentID) {
			ok, err := m.systemSourceVisibleLocked(child.Owner, child.ParentSessionID, child.SpawnedFromEventID)
			if err != nil {
				return contracts.Run{}, err
			}
			if !ok {
				return contracts.Run{}, contracts.ErrNotFound
			}
		}
		return copyRun(old), nil
	}
	if err := defcon.CheckWrite(); err != nil {
		return contracts.Run{}, err
	}
	if child != nil {
		r.InheritTaint(ctx, parent.TaintState)
		limits, err := contracts.ChildLimits(ctx)
		if err != nil {
			return contracts.Run{}, err
		}
		r.Delegated, r.DispatchLimit = true, limits.Workers
		if limits.Workers > 0 {
			tenants, cluster := m.dispatchUsageLocked(ctx)
			load := contracts.DispatchLoad{Tenant: tenants[r.Owner.TenantID], Cluster: cluster}
			if !load.Admit(r.Mode, limits) {
				return contracts.Run{}, api.ErrConflict
			}
		}
		if err := m.createTaskLocked(*child); err != nil {
			return contracts.Run{}, err
		}
		if parent.ID != "" && !time.Now().Before(parent.LeaseExpiresAt) {
			delete(m.sessions, child.ID)
			return contracts.Run{}, contracts.ErrStaleLeaseFence
		}
	} else {
		h, err := m.find(r.Owner, r.SessionID)
		if err != nil {
			return contracts.Run{}, err
		}
		if err := contracts.BindRunSession(&r, h.session); err != nil {
			return contracts.Run{}, err
		}
		r.AgentVersion = admissionVersion
		if err := m.admitTurnLocked(ctx, h, r, contracts.ExplicitQueue(ctx)); err != nil {
			return contracts.Run{}, err
		}
	}
	r.TraceParent, r.TraceState = telemetry.Serialize(ctx)
	r.CreatedAt = time.Now().UTC()
	if m.runs == nil {
		m.runs = make(map[string]contracts.Run)
	}
	m.addDescendantsLocked(parent.ID, 1)
	m.runOrder = append(m.runOrder, r.ID)
	updated := m.storeStatusLocked(r)
	if q, ok := m.sessions[r.SessionID].queueItems[r.ID]; ok {
		m.streamLocked(r, contracts.QueueEvent(r, r.ID, q.Status))
	}
	return updated, nil
}

func (m *Memory) dispatchUsageLocked(ctx context.Context) (map[string]contracts.DispatchUsage, contracts.DispatchUsage) {
	tenants := make(map[string]contracts.DispatchUsage)
	var cluster contracts.DispatchUsage
	for _, r := range m.runs {
		if !r.Delegated || (r.Status != contracts.RunRunning && r.Status != contracts.RunQueued) || !sameDispatchPool(ctx, r.Owner) {
			continue
		}
		t := tenants[r.Owner.TenantID]
		switch r.Status {
		case contracts.RunRunning:
			t.Active++
			cluster.Active++
		case contracts.RunQueued:
			if r.Mode == harness.Immediate {
				t.Reserved++
				cluster.Reserved++
			} else {
				t.Waiting++
			}
		}
		tenants[r.Owner.TenantID] = t
	}
	return tenants, cluster
}

func (m *Memory) GetRun(ctx context.Context, o api.Scope, id string) (contracts.Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return contracts.Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return contracts.Run{}, contracts.ErrNotFound
	}
	return copyRun(r), nil
}

func (m *Memory) ListRuns(ctx context.Context, o api.Scope, id string, limit int) ([]contracts.Run, error) {
	return m.listRuns(ctx, o, id, limit, "")
}

func (m *Memory) ListWaitingApprovals(ctx context.Context, o api.Scope, id string, limit int) ([]contracts.Run, error) {
	return m.listRuns(ctx, o, id, limit, contracts.RunWaitingApproval)
}

func (m *Memory) ListWaitingInputs(ctx context.Context, o api.Scope, id string, limit int) ([]contracts.Run, error) {
	return m.listRuns(ctx, o, id, limit, contracts.RunWaitingUserInput)
}

func (m *Memory) listRuns(ctx context.Context, o api.Scope, id string, limit int, status contracts.RunStatus) ([]contracts.Run, error) {
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return nil, contracts.ErrNotFound
	}
	out := make([]contracts.Run, 0, limit)
	for i := len(m.runOrder) - 1; i >= 0 && len(out) < limit; i-- {
		r := m.runs[m.runOrder[i]]
		if r.SessionID == id && (status == "" || r.Status == status) {
			out = append(out, copyRun(r))
		}
	}
	return out, nil
}

func (m *Memory) CancelRun(ctx context.Context, o api.Scope, id string) (contracts.Run, error) {
	return m.CancelTurn(ctx, o, id, false)
}

func (m *Memory) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*contracts.Run, error) {
	if err := contracts.ValidWorker(worker, ttl); err != nil {
		return nil, err
	}
	if defcon.Current() >= defcon.SafeReadonly {
		return nil, nil
	}
	limit, err := contracts.MaxCrashTakeovers(ctx)
	if err != nil {
		return nil, err
	}
	limits, err := contracts.ChildLimits(ctx)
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
		if !contracts.MayWorkFor(ctx, r.Owner) {
			continue
		}
		h := m.sessions[r.SessionID]
		if contracts.TerminalRun(r.Status) || h.archived || m.currentTimelineLocked(r.SessionID) != "" || h.queueItems[r.ID].Status == "PENDING" {
			continue
		}
		// Reconcile an expired owner even under pressure. An unstarted
		// weave can wait without holding the session's interactive queue.
		if level >= defcon.ShedLuxury && r.Kind == contracts.KindMemoryWeave && r.Status != contracts.RunRunning {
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
		eligible := r.Status == contracts.RunQueued || (r.Status == contracts.RunRunning && !r.LeaseExpiresAt.After(now)) ||
			((r.Status == contracts.RunWaitingTimer || r.Status == contracts.RunWaitingRemoteJob) && !r.WakeAt.IsZero() && !r.WakeAt.After(now))
		if r.DispatchLimit > 0 && r.Status != contracts.RunRunning {
			load := contracts.DispatchLoad{Tenant: tenants[r.Owner.TenantID], Cluster: cluster}
			blocked = blocked || !load.Claim(r.Mode, r.DispatchLimit, limits)
		}
		if blocked || !eligible || futureCheckpoint(r.Checkpoint, r.Origin, r.Input) {
			continue
		}
		recovery := contracts.AdvanceClaim(&r, limit)
		r.LeaseOwner, r.LeaseExpiresAt, r.WakeAt = worker, now.Add(ttl), time.Time{}
		if r.Status == contracts.RunQuarantined {
			r.Checkpoint = contracts.ClearReplayState(r.Checkpoint)
			r.LeaseOwner, r.LeaseExpiresAt = "", time.Time{}
		}
		r.UpdatedAt = now.UTC()
		m.runs[r.ID] = r
		status := contracts.RunStatusEvent(r)
		if recovery != "" {
			m.streamLocked(r, contracts.RunEvent{Type: recovery, Data: status.Data})
		}
		m.streamLocked(r, status)
		m.swarmTransitionLocked(r)
		if r.Status == contracts.RunQuarantined {
			recordTerminal(ctx, r)
			m.captureRunWebhook(h, r)
			if contracts.LiveAccounting(r.Owner) {
				slog.ErrorContext(ctx, "durable run quarantined after repeated lease expiry", r.QuarantineAttrs(contracts.TenantDigest(r.Owner.TenantID))...)
			}
			m.endTurnLocked(h, r)
			return nil, nil
		}
		claimed := copyRun(r)
		if q, ok := h.queueItems[r.ID]; ok {
			if err := contracts.ApplyQueuedText(&claimed, q.Text); err != nil {
				return nil, err
			}
		}
		return &claimed, nil
	}
	return nil, nil
}

// An in-flight maintenance job still owns its session. Unclaimed maintenance
// yields to foreground runs, including work admitted later in the same room.
func (m *Memory) claimOrderLocked(tenants map[string]contracts.DispatchUsage) []string {
	var active, foreground, maintenance []string
	for _, id := range m.runOrder {
		r := m.runs[id]
		if contracts.TerminalRun(r.Status) {
			continue
		}
		switch {
		case r.Status == contracts.RunRunning:
			active = append(active, id)
		case r.Kind != contracts.KindMemoryWeave:
			foreground = append(foreground, id)
		default:
			maintenance = append(maintenance, id)
		}
	}
	// Stable sorting preserves enqueue order for every parent and session.
	lessBusy := func(a, b string) int {
		return cmp.Compare(tenants[m.runs[a].Owner.TenantID].Active, tenants[m.runs[b].Owner.TenantID].Active)
	}
	if len(tenants) != 0 {
		slices.SortStableFunc(foreground, lessBusy)
		slices.SortStableFunc(maintenance, lessBusy)
	}
	return append(append(active, foreground...), maintenance...)
}

func (m *Memory) leaseLocked(ctx context.Context, claim contracts.Run) (contracts.Run, error) {
	if !contracts.MayWorkFor(ctx, claim.Owner) {
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	r, ok := m.runs[claim.ID]
	if !ok || m.currentTimelineLocked(r.SessionID) != "" || r.Status != contracts.RunRunning || r.LeaseOwner != claim.LeaseOwner || r.LeaseEpoch != claim.LeaseEpoch ||
		r.SessionID != claim.SessionID || r.Owner != claim.Owner || r.DotID != claim.DotID || !time.Now().Before(r.LeaseExpiresAt) {
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	return r, nil
}

func (m *Memory) CheckRunLease(ctx context.Context, claim contracts.Run) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := m.leaseLocked(ctx, claim)
	return err
}

func (m *Memory) MarkPersonalComputerUsed(ctx context.Context, claim contracts.Run) error {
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

func (m *Memory) RenewRunLease(ctx context.Context, claim contracts.Run, ttl time.Duration) error {
	if err := contracts.ValidWorker(claim.LeaseOwner, ttl); err != nil {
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

func (m *Memory) ReleaseRunLease(ctx context.Context, claim contracts.Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	r.Status, r.LeaseOwner, r.LeaseExpiresAt = contracts.RunQueued, "", time.Time{}
	m.storeStatusLocked(r)
	return nil
}

func (m *Memory) CommitRunStep(ctx context.Context, claim contracts.Run, step contracts.RunStep) (contracts.Run, error) {
	if err := contracts.ValidStep(step); err != nil {
		return contracts.Run{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.Run{}, err
	}
	r, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return contracts.Run{}, err
	}
	h := m.sessions[r.SessionID]
	if step.ExpectedLineageRevision != nil && h.session.LineageRevision != *step.ExpectedLineageRevision {
		return contracts.Run{}, api.ErrConflict
	}
	if r.CheckpointStep != claim.CheckpointStep || ((len(step.Events) > 0 || step.WorkspaceCheckpoint != nil || step.InboxItem != nil) && h.session.LastSeq != step.ExpectedHead) {
		return contracts.Run{}, api.ErrConflict
	}
	if err := r.CheckPrivateStep(step); err != nil {
		return contracts.Run{}, err
	}
	var item api.ProactiveInboxItem
	if step.InboxItem != nil {
		item, err = contracts.PrepareInboxItem(r, h.session, step)
		if err != nil {
			return contracts.Run{}, err
		}
	}
	if j := step.PendingMediaJob; j != nil {
		if !contracts.ValidMediaJob(*j, r, step) {
			return contracts.Run{}, api.ErrInvalid
		}
		if m.mediaJobs[j.Operation] != nil {
			return contracts.Run{}, api.ErrConflict
		}
	}
	if step.Plan != nil {
		if err := contracts.ValidatePlanRevision(r, step.Plan, len(m.plans[r.ID])); err != nil {
			return contracts.Run{}, err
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
		e, err := contracts.BindRunEvent(r, raw)
		if err == nil {
			beforeAppend := h.session.LastSeq
			var stored harness.SessionEvent
			stored, err = m.appendEventLocked(e, beforeAppend)
			if err == nil && stored.Seq > beforeAppend {
				err = r.AddCachedTokens(stored.CachedPromptTokens)
			}
		}
		if err != nil {
			rollback()
			return contracts.Run{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		rollback()
		return contracts.Run{}, err
	}
	if !time.Now().Before(r.LeaseExpiresAt) {
		rollback()
		return contracts.Run{}, contracts.ErrStaleLeaseFence
	}
	var prepared *rewind.Checkpoint
	if cp := step.WorkspaceCheckpoint; cp != nil {
		cpCopy := *cp
		if err := contracts.ValidateRunWorkspaceCheckpoint(r, step, h.session.ActiveHead()); err != nil {
			rollback()
			return contracts.Run{}, err
		}
		if err := m.prepareWorkspaceCheckpointLocked(r.Owner, &cpCopy); err != nil {
			rollback()
			return contracts.Run{}, err
		}
		prepared = &cpCopy
	}
	if err := m.recordSwarmOutputLocked(r, step); err != nil {
		rollback()
		return contracts.Run{}, err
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
	for _, e := range step.PlanEvents(h.session.ActiveHead()) {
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
	r.ProjectCheckpoint()
	r.CheckpointStep++
	if r.Status != contracts.RunRunning {
		r.LeaseOwner, r.LeaseExpiresAt = "", time.Time{}
	}
	updated := m.storeStatusLocked(r)
	if contracts.TerminalRun(r.Status) {
		m.endTurnLocked(h, r)
	}
	return updated, nil
}

func (m *Memory) AppendRunEvent(ctx context.Context, claim contracts.Run, ev contracts.RunEvent) error {
	return m.AppendRunEvents(ctx, claim, []contracts.RunEvent{ev})
}

func (m *Memory) AppendRunEvents(ctx context.Context, claim contracts.Run, events []contracts.RunEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := contracts.ValidRunEvents(events); err != nil {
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

func (m *Memory) ListRunEvents(ctx context.Context, o api.Scope, id string, after uint64, limit int) ([]contracts.RunEvent, error) {
	if err := contracts.ValidPage(limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := m.sessions[id]
	if h == nil || h.session.Owner != o {
		return nil, contracts.ErrNotFound
	}
	out := make([]contracts.RunEvent, 0, limit)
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
