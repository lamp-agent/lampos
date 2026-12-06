// Package registry stores the current tenant-authorized agent blueprints and user bindings.
package registry

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/specialists"
	"github.com/lamp-agent/lampos/providers"
)

const (
	DefaultAgentID   = api.DefaultAgentID
	System           = "SYSTEM"
	PublicPlatform   = "PUBLIC_PLATFORM"
	Public           = "PUBLIC"
	Private          = "PRIVATE"
	Companion        = "COMPANION"
	TaskSpecialist   = "TASK_SPECIALIST"
	Active           = "ACTIVE"
	NoSandbox        = api.AgentSandboxNone
	EphemeralOnly    = api.AgentSandboxEphemeral
	PersonalComputer = api.AgentSandboxPersonal
	ClientEdge       = api.AgentSandboxClientEdge
	HybridEdgeCloud  = api.AgentSandboxHybridEdge
	GlobalAndAgent   = "GLOBAL_AND_AGENT"
	AgentOnly        = "AGENT_ONLY"
	NoMemory         = "NONE"
)

var ErrNotFound = errors.New("agent or binding not found")
var ErrUnauthorizedForAgent = api.ErrUnauthorizedForAgent

type Definition struct {
	ID            string    `json:"agent_id"`
	OwnerUserID   string    `json:"owner_user_id,omitempty"`
	Visibility    string    `json:"visibility"`
	Archetype     string    `json:"archetype"`
	LatestVersion int       `json:"latest_version"`
	Status        string    `json:"status"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}
type HarnessDefaults struct {
	DailyTokenQuota int64 `json:"daily_token_quota,omitempty"`
	MaxRunTokens    int64 `json:"max_run_tokens,omitempty"`
	MaxRunSteps     int64 `json:"max_run_steps,omitempty"`
	MaxRunToolCalls int64 `json:"max_run_tool_calls,omitempty"`
	MaxRecentTurns  int   `json:"max_recent_turns"`
	MaxSteps        int   `json:"max_steps"`
	CodeModeEnabled bool  `json:"code_mode_enabled"`
	SyncCallContext bool  `json:"sync_call_context"`

	ModelTier providers.ModelTier `json:"model_tier,omitempty"`
}
type ToolPolicy struct {
	AlwaysLoadedTools []string            `json:"always_loaded_tools"`
	AllowedTools      []string            `json:"allowed_tools"`
	AllowedMCPServers []string            `json:"allowed_mcp_servers"`
	ConnectorScopes   map[string][]string `json:"connector_scopes,omitempty"`
}
type MountedSkill = api.MountedSkill
type Version struct {
	// Platform specialists require an input and output contract. Other blueprints
	// may declare one without acquiring platform delegation or installation rights.
	DelegationContract   *api.DelegationContract   `json:"delegation_contract,omitempty"`
	SpecialistBadge      *specialists.Badge        `json:"specialist_badge,omitempty"`
	AgentID              string                    `json:"agent_id"`
	Version              int                       `json:"version"`
	SystemPrompt         string                    `json:"system_prompt"`
	ModelRoleOverrides   map[string]providers.Role `json:"model_role_overrides"`
	HarnessDefaults      HarnessDefaults           `json:"harness_defaults"`
	ToolPolicy           ToolPolicy                `json:"tool_policy"`
	RemoteTools          []api.RemoteToolSpec      `json:"remote_tools"`
	MountedSkills        []MountedSkill            `json:"mounted_skills"`
	SandboxPolicy        string                    `json:"sandbox_policy"`
	MemoryPolicy         string                    `json:"memory_policy"`
	IFCPolicy            string                    `json:"ifc_policy"`
	BlockUnaligned       bool                      `json:"block_unaligned"`
	AllowedEgressDomains []string                  `json:"allowed_egress_domains"`
	HandoffAgentIDs      []string                  `json:"handoff_agent_ids"`
	CreatedAt            time.Time                 `json:"created_at"`
}

type Binding struct {
	AgentID               string    `json:"agent_id"`
	CustomPersonaOverride string    `json:"custom_persona_override,omitempty"`
	PrimarySessionID      string    `json:"primary_session_id,omitempty"`
	CreatedAt             time.Time `json:"created_at"`
	UpdatedAt             time.Time `json:"updated_at"`
}
type InstallOptions struct {
	ExpectedVersion       int    `json:"expected_version,omitempty"`
	CustomPersonaOverride string `json:"custom_persona_override,omitempty"`
}
type Seed struct {
	Definition Definition
	Version    Version
}
type Snapshot struct {
	// An archived pin can also differ from latest after promotion. Only
	// the session router knows whether this is live canary traffic.
	IsCanary   bool       `json:"-"`
	Definition Definition `json:"definition"`
	Version    Version    `json:"version"`
	Binding    Binding    `json:"binding"`
}

type Store interface {
	Seed(context.Context, []Seed) error
	List(context.Context, api.Scope) ([]Definition, error)
	Create(context.Context, api.Scope, Definition, Version) (Snapshot, error)
	Publish(context.Context, api.Scope, string, Version, ...int) (Version, error)
	Get(context.Context, api.Scope, string, int) (Snapshot, error) // Visible before installation. A positive revision is an optimistic check.
	Bindings(context.Context, api.Scope) ([]Binding, error)
	Install(context.Context, api.Scope, string, InstallOptions) (Binding, error)
	EnsureInstalled(context.Context, api.Scope, string) (Binding, error)
	Resolve(context.Context, api.Scope, string, int) (Snapshot, error) // Requires a binding or a platform specialist. Zero skips the revision precondition.
}
