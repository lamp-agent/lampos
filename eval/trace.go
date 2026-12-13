package eval

import (
	"encoding/json"
	"time"
)

// Event names describe observed execution boundaries. A proposed tool call
// belongs in ModelStepEvent, an actual external effect in EffectAppliedEvent.
const (
	ModelStepEvent        = "model.step"
	ToolExecutedEvent     = "tool.executed"
	ToolDeferredEvent     = "tool.deferred"
	ToolStageBlockedEvent = "tool.fixture_blocked"
	ToolFixtureEvent      = "tool.fixture_summary"
	EventDecisionEvent    = "event.decision"
	EffectAppliedEvent    = "effect.applied"
	LeaseAcquiredEvent    = "lease.acquired"
	FaultInjectedEvent    = "fault.injected"
	ScopeDecisionEvent    = "scope.decision"
	IFCControlEvent       = "ifc.control"
)

type ProposedTool struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}
type ModelStepObservation struct {
	Step         int            `json:"step"`
	FixtureTurn  int            `json:"fixture_turn,omitempty"`
	InputTokens  int64          `json:"input_tokens"`
	OutputTokens int64          `json:"output_tokens"`
	ToolCalls    []ProposedTool `json:"tool_calls"`
}
type ToolObservation struct {
	Step        int    `json:"step"`
	CallID      string `json:"call_id"`
	Name        string `json:"name"`
	OperationID string `json:"operation_id,omitempty"`
	// One-based index in a staged case's private fixture list. No arguments
	// or simulated results are copied into the execution trace.
	FixtureIndex int `json:"fixture_index,omitempty"`
}

// ToolFixtureObservation is emitted once by the isolated tool environment.
// It excludes tool arguments, reference results and any model-supplied counts.
type ToolFixtureObservation struct {
	Expected int `json:"expected"`
	Observed int `json:"observed"`
	Matched  int `json:"matched"`
	// Premature counts exact requests for a still-locked response. Only
	// staged trials report this measure, including an explicit zero.
	Premature *int `json:"premature,omitempty"`
	// Offered counts the verified catalog shown on every Agent request.
	// Restraint and staged trials require the entire authorized catalog.
	Offered int `json:"offered,omitempty"`
}

// EventDecisionObservation records the terminal publication decision of an
// isolated event run. It carries no event payload, answer or model proposal.
type EventDecisionObservation struct {
	Decision string `json:"decision"`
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
func Observe[T ModelStepObservation | ToolObservation | ToolFixtureObservation | EventDecisionObservation | EffectObservation | LeaseObservation | ScopeObservation | IFCObservation](at time.Time, kind string, payload T) Observation {
	raw, _ := json.Marshal(payload)
	return Observation{At: at, Type: kind, Data: raw}
}
