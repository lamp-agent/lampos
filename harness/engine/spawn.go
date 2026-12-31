package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type SpawnRequest struct {
	// OperationID is assigned from the provider's committed tool call at dispatch.
	OperationID   string               `json:"operation_id,omitempty"`
	TargetAgentID string               `json:"target_agent_id,omitempty"`
	Task          string               `json:"task,omitempty"`
	Input         json.RawMessage      `json:"input,omitempty"`
	Mode          harness.DispatchMode `json:"mode"`
	Overrides     RunOverrides         `json:"overrides,omitempty"`
	artifactIDs   []string
}
type delegationProfileKey struct{}

type job struct {
	untrustedDelegation     bool
	child                   harness.Session
	req                     SpawnRequest
	traceParent, traceState string
}
type parentKey struct {
	owner   api.Scope
	session string
}

// Spawn commits the child session and its durable run in one transaction.
// Engines using local workers reserve capacity before creating the child session.
func (h *DynamicHarness) Spawn(ctx context.Context, parent harness.Session, origin harness.SessionEvent, req SpawnRequest) (harness.Session, error) {
	if h.cfg.Agents != nil {
		stored, err := h.cfg.Store.Get(ctx, parent.Owner, parent.ID)
		if err != nil {
			return harness.Session{}, err
		}
		if stored.ID != parent.ID || stored.Owner != parent.Owner || stored.DotID != parent.DotID {
			return harness.Session{}, registry.ErrUnauthorizedForAgent
		}
		parent = stored
	}
	if !h.canDelegate(parent) {
		return harness.Session{}, fmt.Errorf("%w: delegation is unavailable for this session", api.ErrForbidden)
	}
	if req.Mode == "" {
		req.Mode = harness.Immediate
	}
	if req.Mode != harness.Immediate && req.Mode != harness.Queued {
		return harness.Session{}, fmt.Errorf("%w: dispatch mode", api.ErrInvalid)
	}
	childID := uuid()
	if h.cfg.Durable != nil && req.OperationID != "" {
		childID = dispatchID("child", parent.ID, origin.ID, req.OperationID)
	}
	child, err := harness.Spawn(parent, origin, childID)
	if err != nil {
		return child, err
	}
	caller, ok := ctx.Value(delegationProfileKey{}).(HarnessProfile)
	if !ok {
		caller, _, err = h.sessionProfile(ctx, parent, RunOverrides{})
		if err != nil {
			return child, err
		}
	}
	var old store.Run
	if err := h.checkAgentRevision(ctx, parent, caller); err != nil {
		return child, err
	}
	if h.cfg.Durable != nil && req.OperationID != "" {
		old, err = h.cfg.Durable.GetRun(ctx, child.Owner, dispatchID("delegated-run", child.ID))
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return child, err
		}
	}
	target, err := h.delegationTarget(ctx, &child, caller, req.TargetAgentID)
	if err != nil {
		return child, err
	}
	if api.IsSystemAgentID(target.AgentID) && h.cfg.Durable == nil {
		return child, fmt.Errorf("%w: specialist results require durable task execution", api.ErrForbidden)
	}
	if err = h.prepareDelegation(ctx, parent, caller, target, &req); err != nil {
		return child, err
	}
	if h.cfg.Durable != nil || h.cfg.Agents != nil {
		req.Overrides, err = delegatedOverrides(target, caller, req.TargetAgentID, req.Overrides)
		if err != nil {
			return child, err
		}
	}
	profile, err := narrowAgent(target, req.Overrides)
	if err != nil {
		return child, err
	}
	ceilingLimits := req.Overrides
	ceilingLimits.ResponseDirectives = ""
	ceiling, err := json.Marshal(ceilingLimits)
	if err != nil {
		return child, err
	}
	child.DelegationCeiling = string(ceiling)
	if h.cfg.Durable != nil {
		ctx = store.WithParentTaint(ctx, ifc.Snapshot(ctx))
		candidate, err := h.delegatedRun(ctx, parent, child, req, profile, old, "")
		if err != nil {
			return child, err
		}
		admitted, err := h.cfg.Durable.CreateChildRun(h.cfg.dispatchContext(ctx), child, candidate)
		if err == nil {
			recordDelegation(ctx, admitted.ParentRunID, admitted.ID, child.AgentID, admitted.DelegationKind, admitted.AllocatedTokenBudget)
			h.NotifyRunReady(ctx, child.Owner)
		}
		return child, err
	}
	// Serialize admission, durable creation and shutdown. No worker holds mu while running a turn.
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return harness.Session{}, context.Canceled
	}
	if req.Mode == harness.Immediate {
		select {
		case h.slots <- struct{}{}:
		default:
			return harness.Session{}, fmt.Errorf("%w: workers busy", api.ErrConflict)
		}
	} else if h.queued >= h.cfg.QueueCapacity {
		return harness.Session{}, fmt.Errorf("%w: worker queue full", api.ErrConflict)
	}
	if err = h.cfg.Store.CreateTask(ctx, child); err != nil {
		if req.Mode == harness.Immediate {
			<-h.slots
		}
		return harness.Session{}, err
	}
	j := job{child: child, req: req, untrustedDelegation: ifc.Snapshot(ctx).IsTainted}
	recordDelegation(ctx, "", dispatchID("delegated-run", child.ID), child.AgentID, req.delegationKind(), tighter(h.cfg.QuotaLimits.MaxRunTokens, profile.QuotaLimits.MaxRunTokens))
	j.traceParent, j.traceState = telemetry.Serialize(ctx)
	if req.Mode == harness.Queued {
		key := parentKey{parent.Owner, parent.ID}
		q, running := h.queues[key]
		h.queues[key] = append(q, j)
		h.queued++
		if !running {
			h.wg.Add(1)
			go h.consume(key)
		}
	} else {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			defer func() {
				<-h.slots
			}()
			h.work(j)
		}()
	}
	return child, nil
}

func (h *DynamicHarness) consume(key parentKey) {
	defer h.wg.Done()
	for {
		select {
		case <-h.ctx.Done():
			return
		case h.slots <- struct{}{}:
		}
		h.mu.Lock()
		q := h.queues[key]
		if h.closed || len(q) == 0 {
			delete(h.queues, key)
			h.mu.Unlock()
			<-h.slots
			return
		}
		j := q[0]
		q[0] = job{}
		h.queues[key] = q[1:]
		h.queued--
		h.mu.Unlock()
		h.work(j)
		<-h.slots
		h.mu.Lock()
		if len(h.queues[key]) == 0 {
			delete(h.queues, key)
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
	}
}

func (h *DynamicHarness) work(j job) {
	ctx := telemetry.Restore(h.ctx, j.traceParent, j.traceState)
	ctx = withSpecialistArtifacts(ctx, j.child, j.req.artifactIDs)
	err := (TurnDriver{h}).RunTurn(ctx, TurnRequest{Owner: j.child.Owner, SessionID: j.child.ID, Text: j.req.Task, Overrides: j.req.Overrides, delegated: true, untrustedDelegation: j.untrustedDelegation})
	if err != nil {
		h.cfg.Logger.ErrorContext(ctx, "delegated turn failed", "session_id", j.child.ID, "error_kind", fmt.Sprintf("%T", err))
	}
}

func spawnDefinition() json.RawMessage {
	return json.RawMessage(`{"type":"object","oneOf":[{"required":["task"]},{"required":["input","target_agent_id"]}],"properties":{"task":{"type":"string","minLength":1},"input":{"type":"object"},"target_agent_id":{"type":"string","minLength":1,"maxLength":96},"mode":{"enum":["immediate","queued"]},"overrides":{"type":"object"}},"additionalProperties":false}`)
}

func (h *DynamicHarness) delegationTarget(ctx context.Context, child *harness.Session, parent HarnessProfile, id string) (HarnessProfile, error) {
	creating := true
	// A receipt can be lost after the child commits. A retry of that
	// operation must authorize the assigned session, even during a new rollout.
	if h.cfg.Agents != nil {
		stored, err := h.cfg.Store.Get(ctx, child.Owner, child.ID)
		if err == nil {
			expected, pin := parent.AgentID, 0
			if id != "" {
				expected, pin, err = api.ParseAgentReference(id)
				if err != nil {
					return HarnessProfile{}, registry.ErrUnauthorizedForAgent
				}
			}
			if stored.Owner != child.Owner || stored.AgentID != expected || stored.SpecialistVersion != pin || stored.DotID != child.DotID ||
				stored.ParentSessionID != child.ParentSessionID || stored.SpawnedFromEventID != child.SpawnedFromEventID {
				return HarnessProfile{}, registry.ErrUnauthorizedForAgent
			}
			creating = false
		} else if !errors.Is(err, store.ErrNotFound) {
			return HarnessProfile{}, err
		}
	}
	return h.delegationToolTarget(ctx, child, parent, id, "spawn_subagent", creating)
}

func (h *DynamicHarness) delegationToolTarget(ctx context.Context, child *harness.Session, parent HarnessProfile, id, tool string, creating bool) (HarnessProfile, error) {
	if h.cfg.Agents != nil || h.cfg.Durable != nil {
		if !parent.grants(tool) {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
	}
	if id == "" {
		if (tool == "spawn_subagent" && parent.implicitSpawn) || (tool == "spawn_swarm" && parent.implicitSwarm) || api.IsSystemAgentID(parent.AgentID) {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		target := executingSession
		if creating {
			target = proposedSession
		}
		p, err := h.executionSpec(ctx, *child, RunOverrides{}, target)
		child.AgentID, child.AgentVersion = p.AgentID, p.AgentVersion
		return p, err
	}
	ref := id
	id, pin, err := api.ParseAgentReference(ref)
	if err != nil || h.cfg.Agents == nil || !registry.GrantsHandoff(parent.HandoffAgentIDs, id, pin) {
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	if !api.IsSystemAgentID(id) {
		if tool == "spawn_subagent" && parent.implicitSpawn || tool == "spawn_swarm" && parent.implicitSwarm {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		if err := h.checkAppAgent(ctx, child.Owner, id); err != nil {
			return HarnessProfile{}, err
		}
	}
	var v registry.Snapshot
	if creating {
		v, err = registry.RouteNewSession(ctx, h.cfg.Agents, child.Owner, ref, child.ID)
	} else {
		v, err = registry.ResolveSession(ctx, h.cfg.Agents, child.Owner, id, child.ID, 0)
	}
	if err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		return HarnessProfile{}, err
	}
	if v.Definition.ID != id || v.Version.AgentID != id || v.Version.Version < 1 || pin != 0 && v.Version.Version != pin || v.Definition.Archetype != registry.TaskSpecialist || v.Definition.Status != registry.Active {
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	child.SpecialistVersion = pin
	child.AgentID, child.AgentVersion = id, v.Version.Version
	p := h.cfg.Worker
	p.sessionID = child.ID
	p.RealtimeRole = providers.DotRealtime
	return h.assembleAgent(ctx, child.Owner, p, v, RunOverrides{})
}

func delegatedOverrides(target, caller HarnessProfile, id string, requested RunOverrides) (RunOverrides, error) {
	if api.IsSystemAgentID(target.AgentID) {
		// Keep the initiating IFC bounds in the immutable ceiling for recovery.
		if requested.DelegationIFC != nil {
			if err := requested.DelegationIFC.apply(&caller); err != nil {
				return requested, err
			}
		}
		requested.DelegationIFC = &DelegationIFC{Policy: caller.IFCPolicy, BlockUnaligned: caller.BlockUnaligned, Domains: slices.Clone(caller.AllowedEgressDomains)}
	}
	if requested.TargetEdgeDeviceID != "" || requested.TargetMountID != "" {
		return requested, api.ErrUnauthorizedForAgent
	}
	if err := api.ValidateDisabledMiddleware(requested.DisabledMiddleware); err != nil {
		return requested, err
	}
	requested.DisabledMiddleware = mergeDisabled(caller.disabledMiddleware, requested.DisabledMiddleware)
	limits := caller.requestLimits
	for _, v := range []struct {
		out    **int64
		parent *int64
		limit  int64
	}{
		{&requested.MaxRunTokens, limits.MaxRunTokens, target.QuotaLimits.MaxRunTokens},
		{&requested.MaxRunSteps, limits.MaxRunSteps, target.QuotaLimits.MaxRunSteps},
		{&requested.MaxRunToolCalls, limits.MaxRunToolCalls, target.QuotaLimits.MaxRunToolCalls},
	} {
		if v.parent == nil {
			continue
		}
		limit := tighter(*v.parent, v.limit)
		if *v.out == nil {
			*v.out = &limit
		} else if **v.out > limit {
			return requested, registry.ErrUnauthorizedForAgent
		}
	}
	for _, v := range []struct {
		out     **int
		parent  *int
		ceiling int
	}{
		{&requested.MaxRecentTurns, limits.MaxRecentTurns, target.MaxRecentTurns},
		{&requested.MaxContextTokens, limits.MaxContextTokens, target.MaxContextTokens},
		{&requested.MaxSteps, limits.MaxSteps, target.MaxSteps},
		{&requested.MaxToolConcurrency, limits.MaxToolConcurrency, target.MaxToolConcurrency},
	} {
		if v.parent == nil {
			continue
		}
		limit := min(*v.parent, v.ceiling)
		if *v.out == nil {
			*v.out = &limit
		} else if **v.out > limit {
			return requested, registry.ErrUnauthorizedForAgent
		}
	}
	if id != "" {
		// An allowed specialist has its own blueprint. Explicit restrictions
		// on the requesting turn still bound every delegated capability.
		caller = target
		if limits.ToolNames != nil {
			caller.ToolNames = intersection(target.ToolNames, limits.ToolNames)
		}
		if limits.SkillNames != nil {
			caller.SkillNames = intersection(target.SkillNames, limits.SkillNames)
		}
		if limits.CodeModeEnabled != nil {
			caller.CodeModeEnabled = target.CodeModeEnabled && *limits.CodeModeEnabled
		}
		if limits.ComputerAccess != nil {
			caller.ComputerAccess = target.ComputerAccess && *limits.ComputerAccess
		}
	}
	out, err := childOverrides(target, caller, requested)
	if errors.Is(err, api.ErrForbidden) {
		return out, errors.Join(registry.ErrUnauthorizedForAgent, err)
	}
	return out, err
}

// Otherwise-inherited worker grants are intersected with the caller's resolved
// profile before persistence so a restarted child retains its original limits.
func childOverrides(worker, parent HarnessProfile, requested RunOverrides) (RunOverrides, error) {
	if slices.ContainsFunc(requested.ToolNames, func(name string) bool { return edge.ToolOperation(name) != "" }) {
		return requested, api.ErrForbidden
	}
	p, err := ResolveProfile(worker, requested)
	if err != nil {
		return requested, err
	}
	subset := func(granted, allowed, explicit []string) ([]string, error) {
		out := make([]string, 0, len(granted))
		for _, name := range granted {
			if slices.Contains(allowed, name) {
				out = append(out, name)
			} else if explicit != nil {
				return nil, api.ErrForbidden
			}
		}
		return out, nil
	}
	requested.ToolNames, err = subset(p.ToolNames, parent.ToolNames, requested.ToolNames)
	if err != nil {
		return requested, err
	}
	requested.ToolNames = slices.DeleteFunc(requested.ToolNames, func(name string) bool { return edge.ToolOperation(name) != "" })
	requested.SkillNames, err = subset(p.SkillNames, parent.SkillNames, requested.SkillNames)
	if err != nil {
		return requested, err
	}
	if requested.ComputerAccess != nil && *requested.ComputerAccess && !parent.ComputerAccess || requested.CodeModeEnabled != nil && *requested.CodeModeEnabled && !parent.CodeModeEnabled {
		return requested, api.ErrForbidden
	}
	computer, code := p.ComputerAccess && parent.ComputerAccess, p.CodeModeEnabled && parent.CodeModeEnabled
	requested.DisabledMiddleware = mergeDisabled(parent.disabledMiddleware, requested.DisabledMiddleware)
	requested.ComputerAccess, requested.CodeModeEnabled = &computer, &code
	return requested, nil
}

func (h *DynamicHarness) canDelegate(s harness.Session) bool {
	return s.Kind == harness.Primary || s.Kind == harness.Task && h.cfg.Durable != nil && h.cfg.ChildGrant != nil
}

func (r SpawnRequest) delegationKind() string {
	if r.TargetAgentID != "" {
		return "handoff"
	}
	return "spawn_subagent"
}

func (h *DynamicHarness) delegatedRun(ctx context.Context, parent, child harness.Session, req SpawnRequest, profile HarnessProfile, old store.Run, swarmParent string) (store.Run, error) {
	var err error
	input := RunInput{Text: req.Task, SwarmParentRun: swarmParent, Delegated: true, DelegationArtifacts: req.artifactIDs, UntrustedInterop: harness.UntrustedInterop(ctx)}
	if child.AppID != "" {
		participant, ok := api.InitiatingParticipant(ctx)
		if !ok || participant.Validate() != nil {
			return store.Run{}, api.ErrForbidden
		}
		input.Participant = &participant
		origin, ok := ctx.Value(externalOriginKey{}).(externalRunOrigin)
		if !ok {
			return store.Run{}, api.ErrForbidden
		}
		input.ExternalOrigin = &origin
	}
	if old.ID != "" {
		// Reuse the original parent grant across a lease rotation. The
		// creation transaction still checks the caller fence and verifies
		// the task, overrides, source event and owner match the first call.
		var previous RunInput
		if err := json.Unmarshal(old.Input, &previous); err != nil {
			return store.Run{}, err
		}
		input.ParentGrant = previous.ParentGrant
	} else if h.cfg.ChildGrant != nil {
		input.ParentGrant, err = h.cfg.ChildGrant(ctx, parent, child, profile)
		if err != nil {
			return store.Run{}, err
		}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return store.Run{}, err
	}
	overrides, err := json.Marshal(req.Overrides)
	if err != nil {
		return store.Run{}, err
	}
	run := store.Run{ID: dispatchID("delegated-run", child.ID), Owner: child.Owner, DotID: child.DotID, SessionID: child.ID, ParentSessionID: parent.ID, Input: raw, Overrides: overrides, Mode: req.Mode,
		DelegationKind: req.delegationKind(), AllocatedTokenBudget: tighter(h.cfg.QuotaLimits.MaxRunTokens, profile.QuotaLimits.MaxRunTokens)}
	if input.ExternalOrigin != nil {
		run.BotHopCount = input.ExternalOrigin.BotHopCount
	}
	return run, nil
}
