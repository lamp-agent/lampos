// Package evaltrace defines portable, non-authoritative execution provenance.
package evaltrace

type AgentConfig struct {
	DisabledMiddleware []string `json:"disabled_middleware,omitempty"`
	AgentID            string   `json:"agent_id"`
	AgentVersion       int      `json:"agent_version"`
	ModelRole          string   `json:"model_role,omitempty"`
	MaxRecentTurns     int      `json:"max_recent_turns,omitempty"`
	MaxContextTokens   int      `json:"max_context_tokens,omitempty"`
	MaxSteps           int      `json:"max_steps,omitempty"`
	MaxToolConcurrency int      `json:"max_tool_concurrency,omitempty"`
	CodeModeEnabled    bool     `json:"code_mode_enabled"`
	ComputerAccess     bool     `json:"computer_access"`
	ToolNames          []string `json:"tool_names,omitempty"`
	SkillNames         []string `json:"skill_names,omitempty"`
	SandboxPolicy      string   `json:"sandbox_policy,omitempty"`
	MemoryPolicy       string   `json:"memory_policy,omitempty"`
	SystemPromptDigest string   `json:"system_prompt_digest,omitempty"`
	Persona            string   `json:"persona,omitempty"`
	SystemPrompt       string   `json:"system_prompt,omitempty"`
	PromptStatus       string   `json:"prompt_status,omitempty"`
}
