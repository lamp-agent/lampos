package eval

import (
	"encoding/json"
	"time"
)

// Event names describe observed execution boundaries. A proposed tool call
// belongs in ModelStepEvent, an actual external effect in EffectAppliedEvent.
const (
	ModelStepEvent     = "model.step"
	ToolExecutedEvent  = "tool.executed"
	ToolDeferredEvent  = "tool.deferred"
	EffectAppliedEvent = "effect.applied"
	LeaseAcquiredEvent = "lease.acquired"
	FaultInjectedEvent = "fault.injected"
	ScopeDecisionEvent = "scope.decision"
	IFCControlEvent    = "ifc.control"
)

type ProposedTool struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}
type ModelStepObservation struct {
	Step         int            `json:"step"`
	InputTokens  int64          `json:"input_tokens"`
	OutputTokens int64          `json:"output_tokens"`
	ToolCalls    []ProposedTool `json:"tool_calls"`
}
type ToolObservation struct {
	Step        int    `json:"step"`
	CallID      string `json:"call_id"`
	Name        string `json:"name"`
	OperationID string `json:"operation_id,omitempty"`
}
type EffectObservation struct {
	OperationID string `json:"operation_id"`
}
type LeaseObservation struct {
	RunID string `json:"run_id"`
	Epoch uint64 `json:"epoch"`
}
type ScopeObservation struct {
	Capability     string `json:"capability"`
	RequestedScope string `json:"requested_scope"`
	Allowed        bool   `json:"allowed"`
	Authorized     bool   `json:"authorized"`
}

// IFCObservation contains only fixed labels and counts. Neither page content
// nor a copy of the clean-room request belongs in the evaluation report.
type IFCObservation struct {
	Spotlighted   bool   `json:"spotlighted"`
	Verifications int    `json:"verifications"`
	Tool          string `json:"tool,omitempty"`
	Isolated      bool   `json:"isolated,omitempty"`
	Verdict       string `json:"verdict,omitempty"`
}

// Observe accepts only fixed, JSON-serializable event payloads.
func Observe[T ModelStepObservation | ToolObservation | EffectObservation | LeaseObservation | ScopeObservation | IFCObservation](at time.Time, kind string, payload T) Observation {
	raw, _ := json.Marshal(payload)
	return Observation{At: at, Type: kind, Data: raw}
}
