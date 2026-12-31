package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/gateway/connectors"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	agentregistry "github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// The registry chooses the execution lane. A model-supplied lane or host never
// contributes a capability. Keep this list deterministic for persisted grants.
func runScopes(p engine.HarnessProfile) []string {
	var scopes []string
	for _, name := range p.ToolNames {
		if !p.GrantsTool(name) || hands.PersonalTool(name) && p.SandboxPolicy != agentregistry.PersonalComputer && p.SandboxPolicy != agentregistry.HybridEdgeCloud {
			continue
		}
		if name == "run_tool_script" && !p.CodeModeEnabled {
			continue
		}
		scopes = append(scopes, "tool:"+name)
		if op := edge.ToolOperation(name); op != "" {
			scopes = append(scopes, edge.ScopeFor(op))
			continue
		}
		switch name {
		case "spawn_subagent", "spawn_swarm":
			for _, agent := range p.HandoffAgentIDs {
				if id, _, err := api.ParseAgentReference(agent); err == nil {
					scopes = append(scopes, "handoff:"+id)
				}
			}
		case "computer_exec", "computer_terminal":
			scopes = append(scopes, "computer:personal:exec")
			if name == "computer_exec" {
				scopes = append(scopes, hands.SnapshotScope)
			}
		case "computer_install":
			scopes = append(scopes, "computer:personal:install", hands.SnapshotScope)
		case "computer_desktop_snapshot":
			scopes = append(scopes, hands.DesktopGUIScope)
		case "computer_desktop_action":
			scopes = append(scopes, hands.DesktopGUIScope, hands.SnapshotScope)
		case "expose_port", "list_ports":
			scopes = append(scopes, hands.PreviewScope)
		default:
			if hands.BrowserTool(name) {
				scopes = append(scopes, "computer:personal:browser")
			}
		}
	}
	for _, name := range p.SkillNames {
		scopes = append(scopes, "skill:"+name)
		lane, digest := p.SkillBundle(name)
		if binding := hands.SkillBundlePermission(lane, name, digest); binding != "" {
			scopes = append(scopes, hands.ScriptPermission(lane), binding)
			if lane == hands.PersonalLane {
				scopes = append(scopes, hands.SnapshotScope)
			}
		}
	}
	slices.Sort(scopes)
	return slices.Compact(scopes)
}

func profileAgentMatches(p engine.HarnessProfile, s harness.Session) bool {
	id, v, err := api.NormalizeAgentRef(p.AgentID, p.AgentVersion)
	return err == nil && v > 0 && id == s.AgentID
}

func authorizeScopes(requested, allowed []string) error {
	for _, scope := range requested {
		if !slices.Contains(allowed, scope) {
			return api.ErrUnauthorizedForAgent
		}
	}
	return nil
}

func edgeRunScope(scope string) bool {
	return strings.HasPrefix(scope, "edge:") || strings.HasPrefix(scope, "tool:edge_")
}

type boundEdgeTargetKey struct{}

// Explicit user restrictions also bound a handoff to a specialist whose own
// ordinary tool set may differ from that of the source.
func handoffWithinRunLimits(raw json.RawMessage, scopes []string) error {
	var limits engine.RunOverrides
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &limits); err != nil {
			return err
		}
	}
	for _, scope := range scopes {
		kind, name, _ := strings.Cut(scope, ":")
		if kind == "tool" && limits.ToolNames != nil && !slices.Contains(limits.ToolNames, name) ||
			kind == "skill" && limits.SkillNames != nil && !slices.Contains(limits.SkillNames, name) ||
			scope == "tool:run_tool_script" && limits.CodeModeEnabled != nil && !*limits.CodeModeEnabled ||
			(strings.HasPrefix(scope, "computer:personal:") || strings.HasPrefix(scope, "edge:workspace:") || strings.HasPrefix(scope, "tool:edge_")) && limits.ComputerAccess != nil && !*limits.ComputerAccess {
			return api.ErrUnauthorizedForAgent
		}
	}
	return nil
}

// specialistGrant derives a separate execution grant for a named child while
// preserving the immutable source actor and every explicit user restriction.
func (s *service) specialistGrant(ctx context.Context, cfg *engine.Config, parent, child harness.Session, parentGrant identity.Claims, requested []string) (json.RawMessage, error) {
	targetID, targetVersion := child.AgentID, child.AgentVersion
	if cfg.Agents == nil || child.ParentSessionID != parent.ID || !parentGrant.Allows("handoff:"+targetID) {
		return nil, api.ErrUnauthorizedForAgent
	}
	source, err := agentregistry.ResolveSession(ctx, cfg.Agents, parent.Owner, parentGrant.AgentID, parent.ID, parentGrant.AgentVersion)
	if errors.Is(err, agentregistry.ErrNotFound) || errors.Is(err, api.ErrConflict) {
		return nil, api.ErrUnauthorizedForAgent
	}
	if err != nil {
		return nil, err
	}
	if source.Definition.Status != agentregistry.Active || source.Version.AgentID != parentGrant.AgentID ||
		source.Version.Version != parentGrant.AgentVersion || !agentregistry.GrantsHandoff(source.Version.HandoffAgentIDs, targetID, child.SpecialistVersion) {
		return nil, api.ErrUnauthorizedForAgent
	}
	ref := child.AgentReference()
	target, err := agentregistry.RouteNewSession(ctx, cfg.Agents, child.Owner, ref, child.ID)
	if errors.Is(err, agentregistry.ErrNotFound) || errors.Is(err, api.ErrConflict) {
		return nil, api.ErrUnauthorizedForAgent
	}
	if err != nil {
		return nil, err
	}
	if target.Version.AgentID != targetID || target.Version.Version != targetVersion || target.Definition.Status != agentregistry.Active || target.Definition.Archetype != agentregistry.TaskSpecialist || target.Binding.AgentID != targetID {
		return nil, api.ErrUnauthorizedForAgent
	}
	if err := handoffWithinRunLimits(json.RawMessage(parent.DelegationCeiling), requested); err != nil {
		return nil, err
	}
	if parentGrant.Act.RunID != "" {
		parentRun, err := s.runs.GetRun(ctx, parent.Owner, parentGrant.Act.RunID)
		if err != nil {
			return nil, err
		}
		if err := handoffWithinRunLimits(parentRun.Overrides, requested); err != nil {
			return nil, err
		}
	}
	return parentGrant.HandoffSnapshot(child.ID, targetID, targetVersion, requested)
}

func (s *service) configureRunIdentity(cfg *engine.Config) {
	if s.connectorVault.RuntimeEnabled() {
		cfg.CaptureConnectorBindings = s.connectorVault.CaptureBindings
		cfg.PulseSnapshot = s.connectorVault.ReadPulseSnapshot
		cfg.CalendarPrep = s.connectorVault.ExecuteCalendarPrep
	}
	s.captureMCPBindings(cfg)
	if s.config.Edge.Enabled && s.edgeRegistry != nil {
		cfg.EdgeBinding = s.edgeRegistry.Binding
		cfg.EdgeCapabilities = s.edgeRegistry.MountCapabilities
		cfg.EdgeDispatch = func(ctx context.Context, owner api.Scope, q edge.Request) (edge.Response, error) {
			expected, ok := ctx.Value(boundEdgeTargetKey{}).(edge.Target)
			if !ok || expected.DeviceID != q.DeviceID || expected.MountID != q.MountID || owner != q.Owner || q.Validate() != nil {
				return edge.Response{}, api.ErrForbidden
			}
			current, err := s.edgeRegistry.Binding(ctx, owner, q.SessionID)
			if err != nil {
				return edge.Response{}, err
			}
			if current.DeviceID != q.DeviceID || current.MountID != q.MountID {
				return edge.Response{}, api.ErrForbidden
			}
			caps, err := s.edgeRegistry.MountCapabilities(ctx, owner, current)
			if err != nil {
				return edge.Response{}, err
			}
			if !caps.Allows(q.Operation, q.Port) {
				return edge.Response{}, api.ErrForbidden
			}
			passport, err := identity.EdgePassportFromContext(ctx, q, s.checkEdgeExecutionApproval)
			if err != nil {
				return edge.Response{}, err
			}
			q.Passport = passport
			return s.dispatchEdge(ctx, owner, q)
		}
	}
	depth := 1
	if limit := s.config.Durable.MaxSpawnDepth; limit != nil {
		depth = *limit
	}
	cfg.ChildGrant = func(ctx context.Context, parent, child harness.Session, p engine.HarnessProfile) (json.RawMessage, error) {
		if cfg.Agents == nil {
			return nil, api.ErrUnauthorizedForAgent
		}
		if parent.Owner != child.Owner || parent.DotID != child.DotID || child.Kind != harness.Task || child.ParentSessionID != parent.ID || !profileAgentMatches(p, child) {
			return nil, api.ErrForbidden
		}
		stored, err := s.repo.Get(ctx, parent.Owner, parent.ID)
		if err != nil {
			return nil, err
		}
		if stored.DotID != parent.DotID || stored.Owner != parent.Owner {
			return nil, api.ErrForbidden
		}
		parent = stored
		sourceID := parent.AgentID
		targetID, targetVersion := p.AgentID, p.AgentVersion
		if child.AgentVersion != targetVersion {
			return nil, api.ErrUnauthorizedForAgent
		}
		var parentGrant identity.Claims
		var raw json.RawMessage
		leasedParent := identity.HasBoundPassport(ctx)
		if leasedParent {
			raw, err = identity.SnapshotParentGrant(ctx)
			if err != nil {
				return nil, err
			}
			parentGrant, err = identity.RestoreParentGrant(raw, child.Owner, child.DotID, parent.ID)
		} else {
			if parent.Kind != harness.Primary {
				return nil, api.ErrForbidden
			}
			parentProfile, resolveErr := cfg.ResolveExecutionSpec(ctx, parent, engine.RunOverrides{})
			if resolveErr != nil {
				return nil, resolveErr
			}
			parentGrant, err = identity.AgentRootGrant(parent.Owner, parent.DotID, parent.ID, parentProfile.AgentID, parentProfile.AgentVersion, runScopes(parentProfile), depth)
		}
		if err != nil {
			return nil, err
		}
		if parentGrant.AgentID != sourceID || parentGrant.Act.SpawnDepth >= parentGrant.MaxSpawnDepth {
			return nil, api.ErrForbidden
		}
		requested := runScopes(p)
		if api.IsSystemAgentID(child.AgentID) {
			// Paired device access requires its own approved root run. A
			// delegated reviewer can still inspect authorized artifacts.
			requested = slices.DeleteFunc(requested, edgeRunScope)
		} else if slices.ContainsFunc(requested, edgeRunScope) {
			return nil, api.ErrUnauthorizedForAgent
		}
		ceiling, err := cfg.ResolveNewExecutionSpec(ctx, child, engine.RunOverrides{})
		if errors.Is(err, agentregistry.ErrNotFound) || errors.Is(err, api.ErrConflict) {
			return nil, api.ErrUnauthorizedForAgent
		}
		if err != nil {
			return nil, err
		}
		if ceiling.AgentID != targetID || ceiling.AgentVersion != targetVersion {
			return nil, api.ErrUnauthorizedForAgent
		}
		if err := authorizeScopes(requested, runScopes(ceiling)); err != nil {
			return nil, err
		}
		if sourceID != targetID {
			return s.specialistGrant(ctx, cfg, parent, child, parentGrant, requested)
		}
		for _, scope := range requested {
			if !parentGrant.Allows(scope) {
				return nil, api.ErrForbidden
			}
		}
		return parentGrant.HandoffSnapshot(child.ID, targetID, targetVersion, requested)
	}
	cfg.RefreshChildGrant = func(ctx context.Context, child harness.Session, p engine.HarnessProfile, original json.RawMessage) (json.RawMessage, error) {
		if cfg.Agents == nil || child.ParentSessionID == "" || child.Kind != harness.Task || !profileAgentMatches(p, child) {
			return nil, api.ErrUnauthorizedForAgent
		}
		parent, err := s.repo.Get(ctx, child.Owner, child.ParentSessionID)
		if err != nil {
			return nil, err
		}
		grant, err := identity.RestoreParentGrant(original, child.Owner, child.DotID, parent.ID)
		if err != nil {
			return nil, err
		}
		if parent.DotID != child.DotID || parent.AgentID != grant.AgentID || parent.Owner != child.Owner {
			return nil, api.ErrForbidden
		}
		source, err := cfg.ResolveExecutionSpec(ctx, parent, engine.RunOverrides{})
		if err != nil {
			return nil, err
		}
		allowed := runScopes(source)
		if !slices.Contains(allowed, "tool:spawn_subagent") && !slices.Contains(allowed, "tool:spawn_swarm") {
			return nil, api.ErrUnauthorizedForAgent
		}
		requested := runScopes(p)
		if api.IsSystemAgentID(child.AgentID) {
			// Paired device access requires its own approved root run. A
			// delegated reviewer can still inspect authorized artifacts.
			requested = slices.DeleteFunc(requested, edgeRunScope)
		} else if slices.ContainsFunc(requested, edgeRunScope) {
			return nil, api.ErrUnauthorizedForAgent
		}
		if source.AgentID != p.AgentID {
			if !slices.Contains(allowed, "handoff:"+p.AgentID) || !agentregistry.GrantsHandoff(source.HandoffAgentIDs, p.AgentID, child.SpecialistVersion) {
				return nil, api.ErrUnauthorizedForAgent
			}
		} else if err := authorizeScopes(requested, allowed); err != nil {
			return nil, err
		}
		if err := handoffWithinRunLimits(json.RawMessage(parent.DelegationCeiling), requested); err != nil {
			return nil, err
		}
		if err := handoffWithinRunLimits(json.RawMessage(child.DelegationCeiling), requested); err != nil {
			return nil, err
		}
		current, err := cfg.ResolveExecutionSpec(ctx, child, engine.RunOverrides{})
		if err != nil {
			return nil, err
		}
		if current.AgentID != p.AgentID || current.AgentVersion != p.AgentVersion {
			return nil, api.ErrUnauthorizedForAgent
		}
		if err := authorizeScopes(requested, runScopes(current)); err != nil {
			return nil, err
		}
		return grant.RefreshAssignedChildGrantSnapshot(child.ID, p.AgentID, p.AgentVersion, requested)
	}
	cfg.BindRun = func(ctx context.Context, r store.Run, p engine.HarnessProfile) (context.Context, func(), error) {
		var in engine.RunInput
		if err := json.Unmarshal(r.Input, &in); err != nil {
			return nil, nil, err
		}
		session, err := s.repo.Get(ctx, r.Owner, r.SessionID)
		if err != nil {
			return nil, nil, err
		}
		if r.DotID != session.DotID || session.Owner != r.Owner || r.ParentSessionID != session.ParentSessionID || !profileAgentMatches(p, session) {
			return nil, nil, api.ErrForbidden
		}
		if a := in.InboxApproval; a != nil && a.TargetConnector != "" {
			if r.Origin != store.OriginUserTurn || session.AppID != "" {
				return nil, nil, api.ErrForbidden
			}
			ctx = connectors.WithInboxApproval(ctx, a.TargetConnector, a.TargetAccountLabel)
		}
		if r.IsProactive() && session.AppID == "" {
			// A trigger may have been admitted before a membership change.
			// Recheck each execution step, including a worker takeover,
			// before binding a passport or releasing input to a model.
			if err := s.guardOrgRole(ctx, r.Owner, "member"); err != nil {
				return nil, nil, err
			}
		}
		if r.IsProactive() && session.AppID != "" {
			// Scheduler and Runtime must agree on the *current* application
			// grant, including after a lease takeover. A missing marker never
			// upgrades a creator subscription to operator authority.
			current, err := s.localAppPolicy(ctx, appLookup{ID: session.AppID})
			if err != nil {
				return nil, nil, err
			}
			if current.Managed != in.AnalysisOnly || !slices.Contains(current.Allowed, session.AgentID) {
				return nil, nil, api.ErrForbidden
			}
			if current.Managed {
				actor, ok := api.InitiatingParticipant(ctx)
				if !ok || in.Participant == nil || actor.ActorType != "HUMAN" ||
					actor.ActorType != in.Participant.ActorType || actor.ActorID != in.Participant.ActorID ||
					r.Origin != store.OriginProactiveEventBatch || len(runScopes(p)) != 0 {
					return nil, nil, api.ErrForbidden
				}
				if err := store.AuthorizeSessionParticipant(ctx, s.repo, session); err != nil {
					return nil, nil, err
				}
			}
		}
		id, version := p.AgentID, p.AgentVersion
		parentID := r.ParentSessionID
		scopes := runScopes(p)
		var edgeTarget edge.Target
		if !in.UntrustedInterop && !harness.UntrustedInterop(ctx) && s.config.Edge.Enabled && cfg.EdgeDispatch != nil && in.EdgeWorkspace != nil && parentID == "" && session.AppID == "" &&
			!strings.HasPrefix(r.Owner.TenantID, "app.") && r.Origin == store.OriginUserTurn && in.EdgeWorkspace.AgentID == id && in.EdgeWorkspace.AgentVersion == version &&
			edge.ValidBindingID(in.EdgeWorkspace.DeviceID) && edge.ValidBindingID(in.EdgeWorkspace.MountID) {
			edgeTarget = in.EdgeWorkspace.Target
		} else {
			scopes = slices.DeleteFunc(scopes, edgeRunScope)
		}
		if err := handoffWithinRunLimits(r.Overrides, scopes); err != nil {
			return nil, nil, err
		}
		if err := handoffWithinRunLimits(json.RawMessage(session.DelegationCeiling), scopes); err != nil {
			return nil, nil, err
		}
		var parent identity.Claims
		if cfg.Agents == nil {
			return nil, nil, api.ErrUnauthorizedForAgent
		}
		ceiling, err := cfg.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
		if err != nil {
			return nil, nil, err
		}
		if ceiling.AgentID != id || ceiling.AgentVersion != version {
			return nil, nil, api.ErrUnauthorizedForAgent
		}
		if err := authorizeScopes(scopes, runScopes(ceiling)); err != nil {
			return nil, nil, err
		}
		if len(in.ParentGrant) > 0 {
			if parentID == "" {
				return nil, nil, api.ErrForbidden
			}
			parent, err = identity.RestoreParentGrant(in.ParentGrant, r.Owner, r.DotID, parentID)
		} else {
			if parentID != "" {
				return nil, nil, api.ErrForbidden
			}
			parent, err = identity.AgentRootGrant(r.Owner, r.DotID, r.SessionID, id, version, scopes, depth)
		}
		if err != nil {
			return nil, nil, err
		}
		spec := identity.DelegationSpec{AgentID: id, AgentVersion: version, DotID: r.DotID, SessionID: r.SessionID, ParentSessionID: parentID, RunID: r.ID, LeaseEpoch: r.LeaseEpoch, Scopes: scopes}
		check := func(checkCtx context.Context, owner api.Scope, a identity.Actor) error {
			if owner != r.Owner || a.DotID != r.DotID || a.SessionID != r.SessionID || a.RunID != r.ID || a.LeaseEpoch != r.LeaseEpoch || a.AgentID != id || a.AgentVersion != version {
				return api.ErrForbidden
			}
			return s.checkLease(checkCtx, owner, a)
		}
		bind := func(life context.Context) (context.Context, context.CancelFunc, error) {
			return s.runtimeAuthority.BindAgentPassport(life, parent, spec, check)
		}
		bound, stop, err := bind(ctx)
		if err == nil && edgeTarget != (edge.Target{}) {
			bound = context.WithValue(bound, boundEdgeTargetKey{}, edgeTarget)
		}
		if pin, ok := ctx.Value(computerClaimKey{}).(*computerClaim); ok && err == nil {
			pin.mu.Lock()
			pin.bind = bind
			pin.mu.Unlock()
		}
		return bound, stop, err
	}
}

// Computerd checks the current database fence on admission even when the
// caller presents a correctly signed, unexpired passport from an older epoch.
func (s *service) checkLease(ctx context.Context, owner api.Scope, actor identity.Actor) error {
	if api.IsSystemAgentID(actor.AgentID) {
		// Resolve delegation authority from the stored child, never from a name
		// supplied on a manual or release request.
		if s.repo == nil || actor.RunID == "" {
			return api.ErrForbidden
		}
		room, e := s.repo.Get(ctx, owner, actor.SessionID)
		if e != nil || room.AgentID != actor.AgentID {
			return api.ErrForbidden
		}
		if e = s.authorizeSpecialistSession(ctx, room); e != nil {
			return e
		}
	} else if !identity.IsLeaseRelease(ctx) {
		if err := s.authorizeAppAgent(ctx, owner, actor.AgentID); err != nil {
			return err
		}
	}
	if scope := identity.ManualControlScope(ctx); scope != "" {
		if (!identity.ValidUserControlScope(scope) && scope != hands.SpeculativeWakeScope) || identity.IsLeaseRelease(ctx) ||
			identity.IsCancellationProbe(ctx) || actor.RunID != "" || actor.LeaseEpoch != 0 || !hands.ValidSessionID(actor.SessionID) {
			return api.ErrForbidden
		}
		session, err := s.resolveComputerControl(ctx, controlRequest{Owner: owner, ID: actor.SessionID, ControlScope: scope})
		if err != nil {
			return err
		}
		if session.AgentID != actor.AgentID || session.AgentVersion != actor.AgentVersion {
			return api.ErrUnauthorizedForAgent
		}
		return nil
	}
	if s.runs == nil || s.repo == nil || s.agents == nil {
		return errWorkbenchUnavailable
	}
	if owner.Validate() != nil || actor.RunID == "" || actor.SessionID == "" || actor.LeaseEpoch == 0 || !api.ValidAgentID(actor.AgentID) || actor.AgentVersion < 1 {
		return api.ErrForbidden
	}
	if identity.IsCancellationProbe(ctx) {
		if identity.IsLeaseRelease(ctx) {
			return api.ErrForbidden
		}
		return s.runs.CheckRunCancellation(ctx, owner, actor.RunID, actor.SessionID, actor.AgentID, actor.LeaseEpoch)
	}
	r, err := s.runs.GetRun(ctx, owner, actor.RunID)
	if err != nil {
		return err
	}
	release := identity.IsLeaseRelease(ctx)
	if r.SessionID != actor.SessionID || actor.LeaseEpoch > r.LeaseEpoch || !release && r.LeaseEpoch != actor.LeaseEpoch {
		return store.ErrStaleLeaseFence
	}
	session, err := s.repo.Get(ctx, owner, actor.SessionID)
	if err != nil {
		return err
	}
	if session.AgentID != actor.AgentID {
		return api.ErrForbidden
	}
	current, err := agentregistry.ResolveSession(ctx, s.agents, owner, actor.AgentID, actor.SessionID, 0)
	if errors.Is(err, agentregistry.ErrNotFound) || errors.Is(err, api.ErrConflict) {
		return api.ErrForbidden
	}
	if err != nil {
		return err
	}
	if current.Version.AgentID != actor.AgentID || current.Version.Version != actor.AgentVersion || current.Definition.Status != agentregistry.Active {
		return api.ErrUnauthorizedForAgent
	}
	if release {
		return nil
	}
	return s.runs.CheckRunLease(ctx, r)
}

func (s *service) rpcCheckLease(w http.ResponseWriter, r *http.Request) {
	var q identity.LeaseProbe
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	ctx := r.Context()
	if q.CancellationOnly {
		if q.ReleaseOnly || q.ControlScope != "" {
			fail(w, api.ErrInvalid)
			return
		}
		ctx = identity.CancellationProbeContext(ctx)
	}
	if q.ControlScope != "" {
		ctx = identity.ManualControlContext(ctx, q.ControlScope)
	}
	if q.ReleaseOnly {
		ctx = identity.LeaseReleaseContext(ctx)
	}
	if err := s.checkLease(ctx, q.Owner, q.Actor()); err != nil {
		if q.CancellationOnly && errors.Is(err, api.ErrRunCanceled) {
			callProblem(w, http.StatusGone, "run_canceled")
		} else if errors.Is(err, api.ErrForbidden) || errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrStaleLeaseFence) {
			fail(w, api.ErrForbidden)
		} else {
			callProblem(w, http.StatusServiceUnavailable, "lease_store_unavailable")
		}
		return
	}
	writeJSON(w, 200, struct{}{})
}
