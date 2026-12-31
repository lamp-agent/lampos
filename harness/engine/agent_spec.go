package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// ResolveExecutionSpec also serves the runtime's grant issuer, including
// recovery before the scheduler has finished starting.
func (cfg *Config) ResolveExecutionSpec(ctx context.Context, session harness.Session, overrides RunOverrides) (HarnessProfile, error) {
	return (&DynamicHarness{cfg: *cfg}).ResolveExecutionSpec(ctx, session, overrides)
}

// ResolveNewExecutionSpec calculates the grant for a proposed child before
// admission. The admission transaction checks its assignment under lock.
func (cfg *Config) ResolveNewExecutionSpec(ctx context.Context, session harness.Session, overrides RunOverrides) (HarnessProfile, error) {
	return (&DynamicHarness{cfg: *cfg}).executionSpec(ctx, session, overrides, proposedSession)
}

// ResolveExecutionSpec resolves the authorized session revision and the active grant.
func (h *DynamicHarness) ResolveExecutionSpec(ctx context.Context, s harness.Session, o RunOverrides) (HarnessProfile, error) {
	return h.executionSpec(ctx, s, o, executingSession)
}

type specTarget uint8

const (
	executingSession specTarget = iota
	proposedSession
	queuedBusinessTurn
)

func (h *DynamicHarness) executionSpec(ctx context.Context, s harness.Session, o RunOverrides, target specTarget) (HarnessProfile, error) {
	newSession := target == proposedSession
	if len(o.DisabledMiddleware) != 0 && h.middleware != nil {
		if err := h.middleware.Validate(o.DisabledMiddleware); err != nil {
			return HarnessProfile{}, err
		}
	}
	var source *harness.Session
	var err error
	if newSession && api.IsSystemAgentID(s.AgentID) && s.ParentSessionID != "" {
		var parent harness.Session
		parent, err = store.AuthorizeProposedSystemDelegation(ctx, h.cfg.Store, h.cfg.Agents, s)
		if err == nil {
			source = &parent
			err = h.checkAppAgent(ctx, parent.Owner, parent.AgentID)
		}
	} else {
		source, err = h.delegationSource(ctx, s)
	}
	if err != nil {
		return HarnessProfile{}, err
	}
	var base HarnessProfile
	switch s.ProfileKind() {
	case harness.Primary:
		base = h.cfg.Primary
	case harness.Task:
		base = h.cfg.Worker
	default:
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	id, v := s.AgentID, s.AgentVersion
	if newSession && v == 0 && h.cfg.Agents == nil {
		v = 1 // The explicit profile fixture has one built-in revision.
	}
	if id == "" || !newSession && v < 1 {
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	base.AgentID, base.AgentVersion, base.sessionID = id, v, s.ID
	base.RealtimeRole = providers.DotRealtime
	base.requestLimits = o
	base.routingEnabled = s.ParentSessionID == "" && !api.IsSystemAgentID(id)
	if h.cfg.Agents == nil {
		if id != registry.DefaultAgentID || v != 1 {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		base.MemoryPolicy, base.SandboxPolicy = registry.GlobalAndAgent, registry.EphemeralOnly
		if base.ComputerAccess {
			base.SandboxPolicy = registry.PersonalComputer
		}
		if base.SystemPrompt == "" {
			base.SystemPrompt = systemInstructions
		}
		base.pinnedSkills = h.cfg.Skills
		base.configureRouting(h.cfg.ModelRouter, "")
		return ResolveProfile(base, o)
	}
	var spec registry.Snapshot
	if rooms, ok := h.cfg.Agents.(interface {
		RouteBusinessRoom(context.Context, api.Scope, string, string) (registry.Snapshot, error)
	}); ok && newSession && s.ParentSessionID == "" && s.AppID != "" && s.ExternalSessionKey != "" {
		spec, err = rooms.RouteBusinessRoom(ctx, s.Owner, s.AgentReference(), s.ID)
	} else if newSession {
		spec, err = registry.RouteNewSession(ctx, h.cfg.Agents, s.Owner, s.AgentReference(), s.ID)
	} else if turns, ok := h.cfg.Agents.(interface {
		RouteBusinessTurn(context.Context, api.Scope, string, string) (registry.Snapshot, error)
	}); ok && target == queuedBusinessTurn {
		spec, err = turns.RouteBusinessTurn(ctx, s.Owner, id, s.ID)
	} else {
		spec, err = registry.ResolveSession(ctx, h.cfg.Agents, s.Owner, id, s.ID, 0)
	}
	if errors.Is(err, registry.ErrNotFound) {
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	if err != nil {
		return HarnessProfile{}, err
	}
	if spec.Definition.ID != id || spec.Version.AgentID != id || spec.Version.Version < 1 || spec.Definition.Status != registry.Active {
		return HarnessProfile{}, registry.ErrUnauthorizedForAgent
	}
	p, err := h.assembleAgent(ctx, s.Owner, base, spec, o)
	if err != nil || source == nil {
		return p, err
	}
	parent, err := registry.ResolveSession(ctx, h.cfg.Agents, source.Owner, source.AgentID, source.ID, source.AgentVersion)
	if err != nil {
		return HarnessProfile{}, err
	}
	p.sourceBehaviorVersion, p.sourceAuthorityVersion = parent.Version.Version, parent.Definition.LatestVersion
	c := DelegationIFC{Policy: parent.Version.IFCPolicy, BlockUnaligned: parent.Version.BlockUnaligned, Domains: parent.Version.AllowedEgressDomains}
	if c.Policy == "" {
		c.Policy = api.IFCStrictHITL
	}
	err = c.apply(&p)
	return p, err
}

func (h *DynamicHarness) assembleAgent(ctx context.Context, owner api.Scope, p HarnessProfile, spec registry.Snapshot, o RunOverrides) (HarnessProfile, error) {
	v := spec.Version
	p.AgentID, p.AgentVersion, p.authorizationVersion = v.AgentID, v.Version, spec.Definition.LatestVersion
	p.archetype = spec.Definition.Archetype
	p.canary = spec.IsCanary
	p.HandoffAgentIDs = slices.Clone(v.HandoffAgentIDs)
	p.DelegationContract = v.DelegationContract
	p.Persona = spec.Binding.CustomPersonaOverride
	p.SystemPrompt = v.SystemPrompt
	p.QuotaLimits.AgentDailyTokens = tighter(p.QuotaLimits.AgentDailyTokens, v.HarnessDefaults.DailyTokenQuota)
	p.QuotaLimits.MaxRunTokens = tighter(p.QuotaLimits.MaxRunTokens, v.HarnessDefaults.MaxRunTokens)
	p.QuotaLimits.MaxRunSteps = tighter(p.QuotaLimits.MaxRunSteps, v.HarnessDefaults.MaxRunSteps)
	p.QuotaLimits.MaxRunToolCalls = tighter(p.QuotaLimits.MaxRunToolCalls, v.HarnessDefaults.MaxRunToolCalls)
	if p.SystemPrompt == "" {
		p.SystemPrompt = systemInstructions
	}
	p.MemoryPolicy = v.MemoryPolicy
	p.IFCPolicy = registry.RestrictIFCPolicy(v.IFCPolicy, p.IFCPolicy)
	p.BlockUnaligned = p.BlockUnaligned || v.BlockUnaligned
	if p.AllowedEgressDomains != nil {
		p.AllowedEgressDomains = intersection(v.AllowedEgressDomains, p.AllowedEgressDomains)
	} else {
		p.AllowedEgressDomains = v.AllowedEgressDomains
	}
	p.scoped = true
	p.syncCallContext = v.HarnessDefaults.SyncCallContext
	p.SandboxPolicy = v.SandboxPolicy
	p.ComputerAccess = v.SandboxPolicy == registry.PersonalComputer || v.SandboxPolicy == registry.ClientEdge || v.SandboxPolicy == registry.HybridEdgeCloud
	p.CodeModeEnabled = v.HarnessDefaults.CodeModeEnabled && h.cfg.CodeMode != nil
	if v.HarnessDefaults.MaxRecentTurns > 0 {
		p.MaxRecentTurns = min(p.MaxRecentTurns, v.HarnessDefaults.MaxRecentTurns)
	}
	if v.HarnessDefaults.MaxSteps > 0 {
		p.MaxSteps = min(p.MaxSteps, v.HarnessDefaults.MaxSteps)
	}
	if role := v.ModelRoleOverrides["chat"]; role != "" {
		if role != p.ModelRole && !slices.Contains(p.AllowedModelRoles, role) && (p.AgentCeiling != nil && p.AgentCeiling.ModelRole != "" || role != providers.DotChat && role != providers.Worker) {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		p.ModelRole = role
	}
	p.AllowedModelRoles = nil
	p.configureRouting(h.cfg.ModelRouter, v.HarnessDefaults.ModelTier)
	if role := v.ModelRoleOverrides["realtime"]; role != "" {
		p.RealtimeRole = role
	}
	p.mcpServers = slices.Clone(v.ToolPolicy.AllowedMCPServers)
	p.eagerTools = slices.Clone(v.ToolPolicy.AlwaysLoadedTools)
	p.ToolNames = append(slices.Clone(v.ToolPolicy.AllowedTools), p.eagerTools...)
	for _, ref := range p.HandoffAgentIDs {
		id, _, err := api.ParseAgentReference(ref)
		if err != nil {
			return HarnessProfile{}, registry.ErrUnauthorizedForAgent
		}
		if api.IsSystemAgentID(id) {
			p.implicitSpawn = !slices.Contains(p.ToolNames, "spawn_subagent")
			p.implicitSwarm = !slices.Contains(p.ToolNames, "spawn_swarm")
			mounted := []string{"spawn_subagent", "spawn_swarm", "get_task_status", "read_artifact"}
			p.ToolNames = append(p.ToolNames, mounted...)
			p.eagerTools = append(p.eagerTools, mounted...)
			break
		}
	}
	p.remoteTools = make(map[string]api.RemoteToolSpec, len(v.RemoteTools))
	for _, tool := range v.RemoteTools {
		p.remoteTools[tool.Name] = tool
		p.ToolNames = append(p.ToolNames, tool.Name)
	}
	// Resolve installed packages before intersecting deployment ceilings and
	// caller restrictions, exactly like Agent-published business tools.
	if err := h.attachExtensionTools(ctx, owner, &p); err != nil {
		return HarnessProfile{}, err
	}
	var aliases []string
	if m, ok := h.cfg.Tools.(interface {
		MCPGrants(api.Scope, []string) []string
	}); ok {
		aliases = m.MCPGrants(owner, p.mcpServers)
		p.ToolNames = append(p.ToolNames, aliases...)
	}
	p.ToolNames = slices.DeleteFunc(p.ToolNames, func(name string) bool {
		if server, alias := strings.CutPrefix(name, "mcp_"); alias {
			server, _, ok := strings.Cut(server, "__")
			return !ok || !slices.Contains(p.mcpServers, server) || !slices.Contains(aliases, name)
		}
		return (p.MemoryPolicy == registry.NoMemory && (name == "search_memory" || name == "memory_search" || name == "save_memory")) ||
			(p.SandboxPolicy == registry.NoSandbox && name == "run_skill_script")
	})
	slices.Sort(p.ToolNames)
	p.ToolNames = slices.Compact(p.ToolNames)
	p.SkillNames = nil
	mounts := slices.Clone(v.MountedSkills)
	if limit := p.AgentCeiling; limit != nil {
		if limit.ToolNames != nil {
			p.ToolNames = intersection(p.ToolNames, limit.ToolNames)
		}
		if limit.SkillNames != nil {
			mounts = slices.DeleteFunc(mounts, func(m registry.MountedSkill) bool { return !slices.Contains(limit.SkillNames, m.SkillName) })
		}
		if limit.CodeModeEnabled != nil {
			p.CodeModeEnabled = p.CodeModeEnabled && *limit.CodeModeEnabled
		}
		if limit.ComputerAccess != nil {
			p.ComputerAccess = p.ComputerAccess && *limit.ComputerAccess
		}
	}
	for _, m := range mounts {
		p.SkillNames = append(p.SkillNames, m.SkillName)
	}
	p.ToolNames = slices.DeleteFunc(p.ToolNames, func(name string) bool {
		return !p.sandboxPermitsTool(name) || !p.CodeModeEnabled && name == "run_tool_script"
	})
	p, err := narrowAgent(p, o)
	if err != nil {
		return p, err
	}
	mounts = slices.DeleteFunc(mounts, func(m registry.MountedSkill) bool { return !slices.Contains(p.SkillNames, m.SkillName) })
	p.pinnedSkills = nil
	if len(mounts) > 0 {
		var pinned *skills.Registry
		switch source := h.cfg.Skills.(type) {
		case interface {
			PinnedFor(context.Context, api.Scope, []registry.MountedSkill, string) (*skills.Registry, error)
		}:
			var creator api.Scope
			if spec.Definition.Visibility == registry.Private || spec.Definition.Visibility == registry.Public {
				creator = api.Scope{TenantID: owner.TenantID, UserID: spec.Definition.OwnerUserID}
			}
			pinned, err = source.PinnedFor(ctx, creator, mounts, p.SandboxPolicy)
		case interface {
			Pinned(context.Context, []registry.MountedSkill, string) (*skills.Registry, error)
		}:
			pinned, err = source.Pinned(ctx, mounts, p.SandboxPolicy)
		default:
			return HarnessProfile{}, fmt.Errorf("%w: pinned skill registry unavailable", api.ErrInvalid)
		}
		if err != nil {
			return HarnessProfile{}, err
		}
		p.pinnedSkills = pinned
		p.skillMounts = make(map[string]api.MountedSkill, len(mounts))
		for _, m := range mounts {
			p.skillMounts[m.SkillName] = m
		}
	}
	return p, nil
}

// Recheck authority at model and tool dispatch, including proposals from an
// already-open realtime connection or a running JS script.
func (h *DynamicHarness) checkAgentRevision(ctx context.Context, s harness.Session, p HarnessProfile) error {
	source, err := h.delegationSource(ctx, s)
	if err != nil {
		return err
	}
	if source != nil {
		snap, err := registry.ResolveSession(ctx, h.cfg.Agents, source.Owner, source.AgentID, source.ID, source.AgentVersion)
		if err != nil {
			return err
		}
		if p.sourceBehaviorVersion != snap.Version.Version || p.sourceAuthorityVersion != snap.Definition.LatestVersion {
			return registry.ErrUnauthorizedForAgent
		}
	}
	if h.cfg.Agents == nil {
		return nil
	}
	if p.sessionID != s.ID || p.AgentID != s.AgentID || s.ID == "" {
		return registry.ErrUnauthorizedForAgent
	}
	now, err := registry.ResolveSession(ctx, h.cfg.Agents, s.Owner, p.AgentID, s.ID, 0)
	if err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return registry.ErrUnauthorizedForAgent
		}
		return err
	}
	if now.Version.AgentID != p.AgentID || now.Version.Version != p.AgentVersion || now.Definition.Status != registry.Active || p.authorizationVersion != 0 && now.Definition.LatestVersion != p.authorizationVersion {
		return registry.ErrUnauthorizedForAgent
	}
	return nil
}

func (h *DynamicHarness) checkAppAgent(ctx context.Context, owner api.Scope, id string) error {
	if h.cfg.AuthorizeAppAgent != nil {
		return h.cfg.AuthorizeAppAgent(ctx, owner, id)
	}
	if h.interactive && strings.HasPrefix(owner.TenantID, "app.") {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}

func intersection(names, allowed []string) []string {
	out := make([]string, 0, len(names))
	for _, name := range names {
		if slices.Contains(allowed, name) {
			out = append(out, name)
		}
	}
	return out
}

func narrowAgent(base HarnessProfile, o RunOverrides) (HarnessProfile, error) {
	p, err := ResolveProfile(base, o)
	if errors.Is(err, api.ErrForbidden) {
		return p, errors.Join(registry.ErrUnauthorizedForAgent, err)
	}
	return p, err
}

func (h *DynamicHarness) skillRegistry(p HarnessProfile) SkillRegistry {
	if p.AgentID != "" {
		return p.pinnedSkills
	}
	return h.cfg.Skills
}

// SkillBundle returns the execution lane and digest authorized by this
// resolved blueprint, including its deployment and per-run restrictions.
func (p HarnessProfile) SkillBundle(name string) (lane, digest string) {
	if !p.scoped || !p.grants("run_skill_script") || !slices.Contains(p.SkillNames, name) {
		return "", ""
	}
	source, ok := p.pinnedSkills.(*skills.Registry)
	if !ok {
		return "", ""
	}
	digest, ok = source.BundleDigest(name)
	if !ok {
		return "", ""
	}
	switch source.SandboxFor(name) {
	case "headless":
		if p.SandboxPolicy == registry.EphemeralOnly || p.SandboxPolicy == registry.PersonalComputer || p.SandboxPolicy == registry.HybridEdgeCloud {
			return hands.WorkerLane, digest
		}
	case "personal_computer":
		if p.ComputerAccess && p.SandboxPolicy == registry.PersonalComputer {
			return hands.PersonalLane, digest
		}
	}
	return "", ""
}
