package gateway

import (
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

type StorageConfig struct {
	Driver       string `yaml:"driver"`
	RefreshOnHit bool   `yaml:"refresh_ttl_on_hit"`
}

type ProfileConfig struct {
	Primary ProfileSettings `yaml:"primary"`
	Worker  ProfileSettings `yaml:"worker"`
}

// Nil fields inherit built-in defaults. This is the operator policy; requests
// can only narrow grants or select an explicitly authorized model.
type ProfileSettings struct {
	IFCPolicy            string           `yaml:"ifc_policy"`
	BlockUnaligned       bool             `yaml:"block_unaligned"`
	AllowedEgressDomains []string         `yaml:"allowed_egress_domains"`
	ModelRole            providers.Role   `yaml:"model_role"`
	Model                string           `yaml:"model"`
	AllowedRoles         []providers.Role `yaml:"allowed_model_roles"`
	AllowedModels        []string         `yaml:"allowed_models"`
	Recent               *int             `yaml:"max_recent_turns"`
	Tokens               *int             `yaml:"max_context_tokens"`
	Steps                *int             `yaml:"max_steps"`
	Concurrency          *int             `yaml:"max_tool_concurrency"`
	Tools                []string         `yaml:"tool_names"`
	Skills               []string         `yaml:"skill_names"`
	Code                 *bool            `yaml:"code_mode_enabled"`
	Computer             *bool            `yaml:"computer_access"`
}

func (p ProfileSettings) apply(base engine.HarnessProfile) engine.HarnessProfile {
	base.IFCPolicy = p.IFCPolicy
	base.BlockUnaligned = p.BlockUnaligned
	base.AllowedEgressDomains = p.AllowedEgressDomains
	base.AgentCeiling = &engine.RunOverrides{ModelRole: p.ModelRole, ToolNames: p.Tools, SkillNames: p.Skills, ComputerAccess: p.Computer, CodeModeEnabled: p.Code}
	if p.ModelRole != "" {
		base.ModelRole = p.ModelRole
	}
	base.Model = p.Model
	base.AllowedModelRoles = p.AllowedRoles
	base.AllowedModels = p.AllowedModels
	if p.Recent != nil {
		base.MaxRecentTurns = *p.Recent
	}
	if p.Tokens != nil {
		base.MaxContextTokens = *p.Tokens
	}
	if p.Steps != nil {
		base.MaxSteps = *p.Steps
	}
	if p.Concurrency != nil {
		base.MaxToolConcurrency = *p.Concurrency
	}
	if p.Tools != nil {
		base.ToolNames = p.Tools
	}
	if p.Skills != nil {
		base.SkillNames = p.Skills
	}
	if p.Code != nil {
		base.CodeModeEnabled = *p.Code
	}
	if p.Computer != nil {
		base.ComputerAccess = *p.Computer
	}
	return base
}
