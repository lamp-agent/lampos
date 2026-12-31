// Package engine drives server-side turns and realtime sessions through authorized tools and model providers.
package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

type HarnessProfile struct {
	disabledMiddleware   []string
	archetype            string
	QuotaLimits          quota.Limits
	remoteTools          map[string]api.RemoteToolSpec
	extensionBindings    map[string]tools.RuntimeTool
	AgentID              string
	AgentVersion         int
	sessionID            string
	authorizationVersion int
	canary               bool
	SystemPrompt         string
	Persona              string
	responseDirectives   string
	RealtimeRole         providers.Role
	MemoryPolicy         string
	SandboxPolicy        string
	IFCPolicy            string
	BlockUnaligned       bool
	AllowedEgressDomains []string
	HandoffAgentIDs      []string
	DelegationContract   *api.DelegationContract
	// A mounted specialist authorizes only that target. It cannot turn a
	// thin application into a general-purpose worker spawner.
	implicitSpawn          bool
	implicitSwarm          bool
	sourceAuthorityVersion int
	sourceBehaviorVersion  int
	// AgentCeiling carries the operator's explicit configuration. Nil settings
	// allow installed agents to use their declared tools and features.
	AgentCeiling       *RunOverrides
	pinnedSkills       SkillRegistry
	skillMounts        map[string]api.MountedSkill
	eagerTools         []string
	mcpServers         []string
	scoped             bool
	syncCallContext    bool
	requestLimits      RunOverrides
	ModelRole          providers.Role
	modelTier          providers.ModelTier
	routingEnabled     bool
	Model              string
	AllowedModelRoles  []providers.Role
	AllowedModels      []string
	MaxRecentTurns     int
	MaxContextTokens   int
	MaxSteps           int
	MaxToolConcurrency int
	ToolNames          []string
	SkillNames         []string
	CodeModeEnabled    bool
	ComputerAccess     bool
	// RecentOnlyCompaction allows a host to compare the original active-turn
	// projection under identical budgets. It is not a request override.
	RecentOnlyCompaction bool
}

// WindowPolicy describes this session's resolved context budget. Compaction
// selects the appropriate pair based on the session kind.
func (p HarnessProfile) WindowPolicy() harness.WindowPolicy {
	return harness.WindowPolicy{PrimaryTurns: p.MaxRecentTurns, PrimaryTokens: p.MaxContextTokens, TaskTurns: p.MaxRecentTurns, TaskTokens: p.MaxContextTokens}
}

// Nil fields inherit the profile. Empty lists remove every grant.
type RunOverrides struct {
	DelegationIFC      *DelegationIFC `json:"delegation_ifc,omitempty"`
	DisabledMiddleware []string       `json:"disabled_middleware,omitempty"`
	TargetEdgeDeviceID string         `json:"target_edge_device_id,omitempty"`
	TargetMountID      string         `json:"target_mount_id,omitempty"`
	MaxRunTokens       *int64         `json:"max_run_tokens,omitempty"`
	MaxRunSteps        *int64         `json:"max_run_steps,omitempty"`
	MaxRunToolCalls    *int64         `json:"max_run_tool_calls,omitempty"`
	ResponseDirectives string         `json:"response_directives,omitempty"`
	ModelRole          providers.Role `json:"model_role,omitempty"`
	Model              string         `json:"model,omitempty"`
	MaxRecentTurns     *int           `json:"max_recent_turns,omitempty"`
	MaxContextTokens   *int           `json:"max_context_tokens,omitempty"`
	MaxSteps           *int           `json:"max_steps,omitempty"`
	MaxToolConcurrency *int           `json:"max_tool_concurrency,omitempty"`
	ToolNames          []string       `json:"tool_names,omitzero"`
	SkillNames         []string       `json:"skill_names,omitzero"`
	CodeModeEnabled    *bool          `json:"code_mode_enabled,omitempty"`
	ComputerAccess     *bool          `json:"computer_access,omitempty"`

	ModelTier providers.ModelTier `json:"model_tier,omitempty"`
}

func DefaultPrimaryProfile() HarnessProfile {
	return HarnessProfile{ModelRole: providers.DotChat, MaxRecentTurns: 10, MaxContextTokens: 8000, MaxSteps: 8, MaxToolConcurrency: 4, ToolNames: []string{"canvas_create", "canvas_patch", "canvas_read", "generate_media", "plan_write", "plan_update", "schedule_wakeup", "list_wakeups", "cancel_wakeup", "spawn_swarm", "spawn_subagent", "get_task_status", "search_memory", "search_tools", "read_artifact", "unload_skills"}}
}

func DefaultWorkerProfile() HarnessProfile {
	return HarnessProfile{ModelRole: providers.Worker, MaxRecentTurns: 50, MaxContextTokens: 64000, MaxSteps: 16, MaxToolConcurrency: 4, ToolNames: []string{"canvas_create", "canvas_patch", "canvas_read", "generate_media", "plan_write", "plan_update", "schedule_wakeup", "list_wakeups", "cancel_wakeup", "spawn_swarm", "search_tools", "read_artifact", "unload_skills"}}
}

// An operator may configure IFC independently of the model and tool profile.
func withIFCSettings(base, settings HarnessProfile) HarnessProfile {
	base.IFCPolicy = settings.IFCPolicy
	base.BlockUnaligned = settings.BlockUnaligned
	base.AllowedEgressDomains = settings.AllowedEgressDomains
	return base
}

func narrowGrants(base, override []string) ([]string, error) {
	if override == nil {
		return slices.Clone(base), nil
	}
	for _, name := range override {
		if !slices.Contains(base, name) {
			return nil, fmt.Errorf("%w: ungranted name %q", api.ErrForbidden, name)
		}
	}
	return slices.Clone(override), nil
}

func ResolveProfile(base HarnessProfile, o RunOverrides) (HarnessProfile, error) {
	p := base
	if err := api.ValidateDisabledMiddleware(o.DisabledMiddleware); err != nil {
		return p, err
	}
	p.disabledMiddleware = mergeDisabled(base.disabledMiddleware, o.DisabledMiddleware)
	if len(p.disabledMiddleware) > 64 {
		return p, api.ErrInvalid
	}
	// Empty operator settings inherit the selected Agent's policy. Once the
	// Agent is assigned, the default is approval even for a profile fixture.
	if p.IFCPolicy == "" && p.AgentID != "" {
		p.IFCPolicy = api.IFCStrictHITL
	}
	if p.IFCPolicy != "" && !api.ValidIFCPolicy(p.IFCPolicy) {
		return p, fmt.Errorf("%w: invalid IFC policy", api.ErrInvalid)
	}
	if o.DelegationIFC != nil {
		if err := o.DelegationIFC.apply(&p); err != nil {
			return p, err
		}
	}
	if p.AllowedEgressDomains != nil {
		domains, err := registry.NormalizeEgressDomains(p.AllowedEgressDomains)
		if err != nil {
			return p, err
		}
		p.AllowedEgressDomains = domains
	}
	if err := validateEdgeOverride(o); err != nil {
		return p, err
	}
	for _, v := range []struct {
		lim       *int64
		requested *int64
	}{
		{&p.QuotaLimits.MaxRunTokens, o.MaxRunTokens}, {&p.QuotaLimits.MaxRunSteps, o.MaxRunSteps}, {&p.QuotaLimits.MaxRunToolCalls, o.MaxRunToolCalls},
	} {
		if v.requested == nil {
			continue
		}
		if *v.requested <= 0 {
			return p, api.ErrInvalid
		}
		if *v.lim != 0 && *v.requested > *v.lim {
			return p, api.ErrForbidden
		}
		*v.lim = *v.requested
	}
	if err := p.QuotaLimits.Validate(); err != nil {
		return p, err
	}
	if !api.ValidResponseDirectives(o.ResponseDirectives) {
		return p, fmt.Errorf("%w: invalid response directives", api.ErrInvalid)
	}
	p.responseDirectives = o.ResponseDirectives
	p.AllowedModels = slices.Clone(base.AllowedModels)
	p.AllowedModelRoles = slices.Clone(base.AllowedModelRoles)
	if o.ModelRole != "" {
		if o.ModelRole != base.ModelRole && !slices.Contains(base.AllowedModelRoles, o.ModelRole) {
			return p, fmt.Errorf("%w: model role not granted", api.ErrForbidden)
		}
		p.ModelRole = o.ModelRole
	}
	switch p.ModelRole {
	case providers.DotChat, providers.Worker, providers.Compactor, providers.Judge:
	default:
		return p, fmt.Errorf("%w: expected chat model role", api.ErrInvalid)
	}
	if o.Model != "" {
		if o.Model != base.Model && !slices.Contains(base.AllowedModels, o.Model) {
			return p, fmt.Errorf("%w: model not granted", api.ErrForbidden)
		}
		p.Model = o.Model
	}
	if o.ModelRole != "" || p.Model != "" || p.ModelRole != providers.DotChat {
		p.routingEnabled = false
	}
	if o.ModelTier != "" {
		if !o.ModelTier.Valid() {
			return p, fmt.Errorf("%w: invalid model tier", api.ErrInvalid)
		}
		if !p.routingEnabled || !p.modelTier.Permits(o.ModelTier) {
			return p, fmt.Errorf("%w: model tier not granted", api.ErrForbidden)
		}
		p.modelTier = o.ModelTier
	}
	for _, setting := range []struct {
		out      *int
		override *int
	}{
		{&p.MaxRecentTurns, o.MaxRecentTurns}, {&p.MaxContextTokens, o.MaxContextTokens}, {&p.MaxSteps, o.MaxSteps}, {&p.MaxToolConcurrency, o.MaxToolConcurrency},
	} {
		if setting.override != nil {
			if *setting.override > *setting.out {
				return p, fmt.Errorf("%w: limit exceeds profile", api.ErrForbidden)
			}
			*setting.out = *setting.override
		}
		if *setting.out < 1 {
			return p, fmt.Errorf("%w: nonpositive run limit", api.ErrInvalid)
		}
	}
	for _, setting := range []struct {
		out      *bool
		override *bool
	}{{&p.CodeModeEnabled, o.CodeModeEnabled}, {&p.ComputerAccess, o.ComputerAccess}} {
		if setting.override != nil {
			if *setting.override && !*setting.out {
				return p, fmt.Errorf("%w: feature disabled by profile", api.ErrForbidden)
			}
			*setting.out = *setting.override
		}
	}
	var err error
	if p.ToolNames, err = narrowGrants(base.ToolNames, o.ToolNames); err != nil {
		return p, err
	}
	p.SkillNames, err = narrowGrants(base.SkillNames, o.SkillNames)
	return p, err
}

func (p HarnessProfile) grants(name string) bool {
	return p.sandboxPermitsTool(name) && slices.Contains(p.ToolNames, name)
}

func (p HarnessProfile) sandboxPermitsTool(name string) bool {
	if strings.HasPrefix(name, "edge_") {
		return p.ComputerAccess && p.edgePolicy() && edge.ToolOperation(name) != ""
	}
	if p.edgePolicy() {
		if hands.PersonalTool(name) {
			return p.ComputerAccess && p.SandboxPolicy == api.AgentSandboxHybridEdge && hands.BrowserTool(name)
		}
		if name == "run_skill_script" && p.SandboxPolicy == api.AgentSandboxClientEdge {
			return false
		}
	}
	if (name == "expose_port" || name == "list_ports") && p.SandboxPolicy != api.AgentSandboxPersonal {
		return false
	}
	if name == "computer_desktop_snapshot" || name == "computer_desktop_action" {
		return p.ComputerAccess && p.SandboxPolicy == api.AgentSandboxPersonal
	}
	if !p.ComputerAccess && hands.PersonalTool(name) {
		return false
	}
	return true
}

func (p HarnessProfile) edgePolicy() bool {
	return p.SandboxPolicy == api.AgentSandboxClientEdge || p.SandboxPolicy == api.AgentSandboxHybridEdge
}

// GrantsTool applies the same sandbox and blueprint ceiling used at dispatch.
func (p HarnessProfile) GrantsTool(name string) bool { return p.grants(name) }
