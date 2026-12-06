package traffic

import (
	"encoding/json"
	"time"
)

// ToolReceipt is private drill evidence scoped to the authenticated owner and session.
type ToolReceipt struct {
	Compartment
	SessionID   string          `json:"session_id"`
	RunID       string          `json:"run_id,omitempty"`
	OperationID string          `json:"operation_id"`
	ToolName    string          `json:"tool_name"`
	Arguments   json.RawMessage `json:"args"`
	Result      json.RawMessage `json:"result"`
	RecordedAt  time.Time       `json:"recorded_at"`
}
