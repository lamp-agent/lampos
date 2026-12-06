package api

import "time"

// RunUsage holds inclusive input tokens (cached tokens are a subset) and
// costs in integer micro-US dollars, with missing prices counted explicitly.
type RunUsage struct {
	VerifierCalls int64 `json:"verifier_calls"`
	UnpricedCalls int64 `json:"unpriced_calls"`
	InputTokens   int64 `json:"input_tokens"`
	CachedTokens  int64 `json:"cached_tokens"`
	OutputTokens  int64 `json:"output_tokens"`
	ToolCalls     int64 `json:"tool_calls"`
	ChildRuns     int64 `json:"child_runs"`
	CostMicros    int64 `json:"cost_micros"`
}

type TraceNode struct {
	RunID                  string    `json:"run_id"`
	ParentRunID            string    `json:"parent_run_id,omitempty"`
	SessionID              string    `json:"session_id"`
	AgentID                string    `json:"agent_id"`
	AgentVersion           int       `json:"agent_version"`
	Status                 string    `json:"status"`
	DelegationKind         string    `json:"delegation_kind"`
	AllocatedTokenBudget   int64     `json:"allocated_token_budget"`
	OffloadedArtifactBytes int64     `json:"offloaded_artifact_bytes"`
	ReturnedSummaryChars   int64     `json:"returned_summary_chars"`
	BotHopCount            int       `json:"bot_hop_count"`
	CreatedAt              time.Time `json:"created_at"`
	UpdatedAt              time.Time `json:"updated_at"`
	SelfUsage              RunUsage  `json:"self_usage"`
	SubtreeUsage           RunUsage  `json:"subtree_usage"`
	BarrierWaitMS          int64     `json:"barrier_wait_ms,omitempty"`
	FastestMemberMS        int64     `json:"fastest_member_ms,omitempty"`
	SlowestStragglerMS     int64     `json:"slowest_straggler_ms,omitempty"`
	StragglerAgentID       string    `json:"straggler_agent_id,omitempty"`
}

type TraceTree struct {
	RootRunID string      `json:"root_run_id"`
	Nodes     []TraceNode `json:"nodes"`
}
