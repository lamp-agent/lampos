package api

import "time"

const (
	MemoryViaAutomatic = "automatic"
	MemoryViaSearch    = "search"
	MemoryViaBoth      = "both"
)

// MemoryUse identifies an authorized final answer that received this
// version of a saved fact. No task title, prompt or answer is embedded.
type MemoryUse struct {
	RunID      string    `json:"run_id"`
	SessionID  string    `json:"session_id"`
	AgentID    string    `json:"agent_id"`
	AnswerSeq  uint64    `json:"answer_seq"`
	AnsweredAt time.Time `json:"answered_at"`
	Via        string    `json:"via"`
}

type MemoryUses struct {
	Items          []MemoryUse `json:"items"`
	RecentRunLimit int         `json:"recent_run_limit"`
}
