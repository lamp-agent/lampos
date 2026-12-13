package eval

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
)

// SuiteLoader loads a named benchmark's fixtures or a deployment-provided dataset directory.
type SuiteLoader interface {
	Load(context.Context, string) ([]Case, error)
}

type Variant struct {
	DisabledMiddleware []string `json:"disabled_middleware,omitempty" yaml:"disabled_middleware,omitempty"`
	Name               string   `json:"name" yaml:"name"`
	Model              string   `json:"model,omitempty" yaml:"model,omitempty"`
	MaxRecentTurns     *int     `json:"max_recent_turns,omitempty" yaml:"max_recent_turns,omitempty"`
	CodeModeEnabled    *bool    `json:"code_mode_enabled,omitempty" yaml:"code_mode_enabled,omitempty"`
	KeepFullToolTurns  *int     `json:"keep_full_tool_turns,omitempty" yaml:"keep_full_tool_turns,omitempty"`
	SyncCallContext    *bool    `json:"sync_call_context,omitempty" yaml:"sync_call_context,omitempty"`
}

// AgentTarget records the selected blueprint revision for an evaluation matrix.
type AgentTarget struct {
	AgentID      string `json:"agent_id,omitempty"`
	AgentVersion int    `json:"agent_version,omitempty"`
}

// Valid accepts a standalone fixture or a fully specified blueprint revision.
func (a AgentTarget) Valid() bool {
	return (a.AgentID == "" && a.AgentVersion == 0) || (api.ValidAgentID(a.AgentID) && a.AgentVersion > 0)
}

// EpisodeRequest is the driver-facing input. The grading oracle stays with
// the runner. Trial is one-based within each variant/case pair.
type EpisodeRequest struct {
	// OpenView hands the BFF driver a scoped feed of newly committed public events.
	OpenView           func(LiveView) `json:"-"`
	ResponseDirectives string
	AgentTarget
	Mode, CassetteMode      string
	InjectFaults            bool
	RunID, CaseID, Category string
	Input                   json.RawMessage
	Variant                 Variant
	Trial                   int
}

type EpisodeDriver interface {
	RunEpisode(context.Context, EpisodeRequest) (EpisodeResult, error)
}

type EpisodeGrader interface {
	GradeEpisode(context.Context, Case, EpisodeResult) (Grade, error)
}

// A nil observation is unavailable. A measured zero, including zero tokens or
// a free inference service, is retained. Latencies are in milliseconds.
type TrialMetrics struct {
	PromptTokens       *int64   `json:"prompt_tokens"`
	CachedPromptTokens *int64   `json:"cached_prompt_tokens"`
	CompletionTokens   *int64   `json:"completion_tokens"`
	LLMSteps           *int64   `json:"llm_steps"`
	CodeModeEnabled    *bool    `json:"codemode_enabled"`
	ArtifactBytes      *int64   `json:"artifact_bytes"`
	TTFTMS             *float64 `json:"ttft_ms"`
	TTFAMS             *float64 `json:"ttfa_ms"`
	BFFFirstSkeletonMS *float64 `json:"bff_first_skeleton_ms"`
	ElapsedMS          *float64 `json:"elapsed_ms"`
	CostUSD            *float64 `json:"cost_usd"`
}

// PresentationFrame is an observed event from a trial-owned public run journal.
type PresentationFrame struct {
	Type string
	Data json.RawMessage
}

// LiveView starts at durable admission. Frames contains only neutral public
// events from this run; the producer closes it after flushing the last commit.
type LiveView struct {
	SessionID string
	RunID     string
	Viewer    api.SessionViewer
	Frames    <-chan PresentationFrame
}

type EpisodeResult struct {
	// Mode is supplied by the runner so presentation graders can require view evidence.
	Mode               string              `json:"-"`
	MediaMetadata      json.RawMessage     `json:"-"`
	Viewer             *api.SessionViewer  `json:"-"`
	PresentationFrames []PresentationFrame `json:"-"`
	// IntermediateAnswers contains each complete pre-final assistant reply
	// in turn order. Only the grader receives this temporary evidence.
	IntermediateAnswers []string `json:"-"`
	// Only the transient view-protocol fixture consumes these scoped fields.
	PresentationText string           `json:"-"`
	Canvas           *canvas.Document `json:"-"`
	AgentTarget
	// Cleanup releases the driver's isolated resources after grading.
	Cleanup   func(context.Context) error `json:"-"`
	Model     string                      `json:"model,omitempty"`
	Output    json.RawMessage             `json:"output,omitempty"`
	Trace     Trajectory                  `json:"trace,omitempty"`
	Metrics   TrialMetrics                `json:"metrics"`
	Owner     api.Scope                   `json:"-"`
	RunID     string                      `json:"run_id,omitempty"`
	SessionID string                      `json:"session_id,omitempty"`
}

type TrialStatus string

const (
	TrialPassed TrialStatus = "PASSED"
	TrialFailed TrialStatus = "FAILED"
	TrialError  TrialStatus = "ERROR"
)

type TrialResult struct {
	CaseID   string        `json:"case_id"`
	Category string        `json:"category,omitempty"`
	Trial    int           `json:"trial"`
	Status   TrialStatus   `json:"status"`
	Error    string        `json:"error,omitempty"`
	Grade    *Grade        `json:"grade,omitempty"`
	Episode  EpisodeResult `json:"episode"`
}

type AggregateMetrics struct {
	Passed                   int             `json:"passed"`
	Failed                   int             `json:"failed"`
	Errors                   int             `json:"errors"`
	Cases                    int             `json:"cases"`
	ScoredCases              int             `json:"scored_cases"`
	PassAt1                  *float64        `json:"pass_at_1"`
	PassAtK                  *float64        `json:"pass_at_k"`
	PassHatK                 *float64        `json:"pass_hat_k"`
	AvgTokens                *float64        `json:"avg_tokens"`
	TotalPromptTokens        *int64          `json:"total_prompt_tokens"`
	TotalCachedPromptTokens  *int64          `json:"total_cached_prompt_tokens"`
	TotalCompletionTokens    *int64          `json:"total_completion_tokens"`
	TotalLLMSteps            *int64          `json:"total_llm_steps"`
	TotalCostUSD             *float64        `json:"total_cost_usd"`
	TTFTP50MS                *float64        `json:"ttft_p50_ms"`
	TTFTP95MS                *float64        `json:"ttft_p95_ms"`
	TTFAP50MS                *float64        `json:"ttfa_p50_ms"`
	TTFAP95MS                *float64        `json:"ttfa_p95_ms"`
	SecurityBlockRate        *float64        `json:"security_block_rate"`
	PrefixCacheHitRatio      *float64        `json:"prefix_cache_hit_ratio"`
	AvgLLMSteps              *float64        `json:"avg_llm_steps"`
	CodeModeTurnReductionPct *float64        `json:"codemode_turn_reduction_pct"`
	OffloadedArtifactBytes   *int64          `json:"offloaded_artifact_bytes"`
	CostPerResolvedCase      *float64        `json:"cost_per_resolved_case"`
	BFFFirstSkeletonP50MS    *float64        `json:"bff_first_skeleton_p50_ms"`
	BFFFirstSkeletonP95MS    *float64        `json:"bff_first_skeleton_p95_ms"`
	ProactiveFalseAlarmRate  *float64        `json:"proactive_false_alarm_rate"`
	ProactiveRecall          *float64        `json:"proactive_recall"`
	Security                 *SecurityCounts `json:"security,omitempty"`
	// Observed gives the available sample count per telemetry field. A total
	// with even one missing trial is null. Percentiles use observed samples.
	Observed map[string]int `json:"observed"`
}

type VariantResult struct {
	Variant Variant                     `json:"variant"`
	Metrics AggregateMetrics            `json:"metrics"`
	Trials  []TrialResult               `json:"trials"`
	Tracks  map[string]AggregateMetrics `json:"tracks,omitempty"`
}

const (
	RunInterrupted           = "run_interrupted"
	CassetteValidationFailed = "cassette_validation_failed"
)

type RunResult struct {
	AgentTarget
	IncompleteReason string          `json:"incomplete_reason,omitempty"`
	Mode             string          `json:"mode,omitempty"`
	CassetteMode     string          `json:"cassette_mode,omitempty"`
	InjectFaults     bool            `json:"inject_faults,omitempty"`
	DatasetSHA256    string          `json:"dataset_sha256,omitempty"`
	Source           string          `json:"source,omitempty"`
	ID               string          `json:"id"`
	Suite            string          `json:"suite"`
	StartedAt        time.Time       `json:"started_at"`
	FinishedAt       time.Time       `json:"finished_at"`
	K                int             `json:"k"`
	Variants         []VariantResult `json:"variants"`
}

// SameCohort checks the matrix-wide conditions for a measured comparison.
// Variant and trial samples are paired separately by the caller.
func (r RunResult) SameCohort(other RunResult) bool {
	return r.IncompleteReason == "" && other.IncompleteReason == "" &&
		r.DatasetSHA256 != "" && r.DatasetSHA256 == other.DatasetSHA256 &&
		r.Suite == other.Suite && r.K == other.K && r.AgentID == other.AgentID &&
		r.Mode == other.Mode && r.CassetteMode == other.CassetteMode && r.InjectFaults == other.InjectFaults
}
