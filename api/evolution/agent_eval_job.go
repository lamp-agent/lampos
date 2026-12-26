package evolution

import "time"

// AgentEvalJobInput pins both independently versioned inputs. Model routing,
// tool grants and grading rules cannot be overridden by an evaluation request.
type AgentEvalJobInput struct {
	OperationID  string `json:"operation_id"`
	AgentVersion int    `json:"agent_version"`
	SuiteVersion int    `json:"suite_version"`
	SuiteSHA256  string `json:"suite_sha256"`
}

// AgentEvalJob contains the committed prefix of a suite. List responses omit
// case details and event metrics. A completed evaluation can include
// incorrect answers.
type AgentEvalJob struct {
	ID           string                 `json:"job_id"`
	AgentID      string                 `json:"agent_id"`
	AgentVersion int                    `json:"agent_version"`
	SuiteVersion int                    `json:"suite_version"`
	SuiteSHA256  string                 `json:"suite_sha256"`
	Status       string                 `json:"status"`
	Total        int                    `json:"total"`
	Completed    int                    `json:"completed"`
	Passed       int                    `json:"passed"`
	Failed       int                    `json:"failed"`
	Errors       int                    `json:"errors"`
	Cases        []AgentEvalCaseResult  `json:"cases,omitempty"`
	EventMetrics *AgentEvalEventMetrics `json:"event_metrics,omitempty"`
	FailureCode  string                 `json:"failure_code,omitempty"`
	CreatedAt    time.Time              `json:"created_at"`
	UpdatedAt    time.Time              `json:"updated_at"`
}

// AgentEvalEventMetrics counts decisions on the pinned suite's event cases.
// A positive means a brief should be published. A wrong message can still
// be a correct publication. Pending counts uncommitted cases, including the
// unfinished suffix of a stopped job. Errors and unknown decisions do not
// contribute to rates. A rate with no measured denominator is JSON null.
type AgentEvalEventMetrics struct {
	Total             int      `json:"total"`
	Pending           int      `json:"pending"`
	Errors            int      `json:"errors"`
	Unknown           int      `json:"unknown"`
	TruePositives     int      `json:"true_positives"`
	FalsePositives    int      `json:"false_positives"`
	TrueNegatives     int      `json:"true_negatives"`
	FalseNegatives    int      `json:"false_negatives"`
	Recall            *float64 `json:"recall"`
	FalsePositiveRate *float64 `json:"false_positive_rate"`
	MissRate          *float64 `json:"miss_rate"`
}

type AgentEvalCaseResult struct {
	EventDecision   string  `json:"event_decision,omitempty"`
	ID              string  `json:"id"`
	Status          string  `json:"status"`
	Output          string  `json:"output,omitempty"`
	Truncated       bool    `json:"truncated,omitempty"`
	ElapsedMS       float64 `json:"elapsed_ms"`
	Model           string  `json:"model,omitempty"`
	ReasoningEffort string  `json:"reasoning_effort,omitempty"`
	// Tool fixtures use the durable driver even when continuation is disabled.
	// Count each restored assistant batch on each successful model request.
	ContinuationMode string `json:"continuation_mode,omitempty"`
	ReplayedBatches  *int   `json:"replayed_batches,omitempty"`
	ErrorCode        string `json:"error_code,omitempty"`
	Steps            int64  `json:"steps"`
	// A measured zero requires the model to decline every offered tool.
	// A missing counter carries no tool assertion.
	ToolCallsExpected *int `json:"tool_calls_expected,omitempty"`
	ToolCallsObserved int  `json:"tool_calls_observed,omitempty"`
	ToolCallsMatched  int  `json:"tool_calls_matched,omitempty"`
	// Subset of unmatched proposals that requested a future stage early.
	// A staged trial reports zero explicitly. Unmeasured trials omit it.
	ToolCallsPremature *int   `json:"tool_calls_premature,omitempty"`
	StateMatched       *bool  `json:"state_matched,omitempty"`
	EffectsMatched     *bool  `json:"effects_matched,omitempty"`
	CheckedTurns       []int  `json:"checked_turns,omitempty"`
	FailedTurns        []int  `json:"failed_turns,omitempty"`
	JSONSchemaMatched  *bool  `json:"json_schema_matched,omitempty"`
	InputTokens        *int64 `json:"input_tokens,omitempty"`
	CachedTokens       *int64 `json:"cached_tokens,omitempty"`
	OutputTokens       *int64 `json:"output_tokens,omitempty"`
	// CostMicros is the estimated USD cost in millionths. It is absent if
	// any step lacks a complete usage receipt or an endpoint tariff.
	CostMicros *int64 `json:"cost_micros,omitempty"`
}
