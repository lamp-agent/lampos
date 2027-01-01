// Package evolution contains the wire and persistence contracts of the offline evolution service.
package evolution

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
)

var ErrNotFound = errors.New("evolution resource not found")

const (
	Disabled               = "DISABLED"
	SuggestOnly            = "SUGGEST_ONLY"
	AutoCanary             = "AUTO_CANARY"
	Prompt                 = "PROMPT"
	SkillCrystallization   = "SKILL_CRYSTALLIZATION"
	BrowserWorkflowReady   = "BROWSER_WORKFLOW_READY"
	CrystallizedSkillDrift = "CRYSTALLIZED_SKILL_DRIFT"
	HarnessTuning          = "HARNESS_TUNING"
	Queued                 = "QUEUED"
	Running                = "RUNNING"
	PendingApproval        = "PENDING_APPROVAL"
	CanaryActive           = "CANARY_ACTIVE"
	Promoted               = "PROMOTED"
	RolledBack             = "ROLLED_BACK"
	Rejected               = "REJECTED"
	Failed                 = "FAILED"
	Passed                 = "PASSED"
)

type Policy struct {
	Enabled              bool     `json:"enabled"`
	Mode                 string   `json:"mode"`
	AllowedTargets       []string `json:"allowed_targets"`
	CanaryTrafficPct     int      `json:"canary_traffic_pct"`
	MinCanaryRuns        int      `json:"min_canary_runs"`
	MaxCanaryDays        int      `json:"max_canary_days,omitempty"`
	MaxFrictionRateDelta float64  `json:"max_friction_rate_delta"`
	StatisticalGate      bool     `json:"statistical_gate,omitempty"`
	SignalThreshold      int      `json:"signal_threshold"`
	CandidateCount       int      `json:"candidate_count"`
	MaxGenerations       int      `json:"max_generations,omitempty"`
	MaxPromptGrowthPct   float64  `json:"max_prompt_growth_pct"`
	MinTargetedGain      float64  `json:"min_targeted_gain"`
	MaxAnchorDrop        float64  `json:"max_anchor_drop"`
	MaxTokenGrowthPct    float64  `json:"max_token_growth_pct"`
	MaxLatencyGrowthPct  float64  `json:"max_latency_growth_pct"`
}

// Signal refers to committed evidence. Its payload never contains conversation text.
type Signal struct {
	ID           string    `json:"id"`
	Owner        api.Scope `json:"owner"`
	AgentID      string    `json:"agent_id"`
	AgentVersion int       `json:"agent_version"`
	SessionID    string    `json:"session_id"`
	RunID        string    `json:"run_id,omitempty"`
	Kind         string    `json:"kind"`
	EventSeq     uint64    `json:"event_seq,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type Proposal struct {
	Browser      *BrowserProposal `json:"-"`
	Blueprint    json.RawMessage  `json:"blueprint,omitempty"`
	MutationDiff json.RawMessage  `json:"mutation_diff,omitempty"`
	SkillDigests []string         `json:"synthesized_skill_digests,omitempty"`
	Rejection    string           `json:"rejection,omitempty"`
}

// BrowserProposal is private evidence for reconstructing a proposal under
// the campaign fence. No selectors or trace identifiers enter the public diff.
type BrowserProposal struct {
	SignalID string
	CaseID   string
	Manifest browserflow.Manifest
	Previous *browserflow.Manifest
}

// GeneratedGuidance is reconstructed from the immutable, promoted ancestry
// of a personal Agent. Only the suffixes are editable. Neither an owner
// description nor a caller-provided delimiter establishes this authority.
type GeneratedGuidance struct {
	AppendedPrompt string            `json:"-"`
	Tools          map[string]string `json:"-"`
}

// ValidMutationJSON rejects ambiguous field names, null operations and
// duplicate keys before an architect patch is decoded. In particular only
// an explicit empty string may request deletion of editable guidance.
func ValidMutationJSON(data json.RawMessage) bool {
	if !scanDocument(string(data), func(key string, depth int) bool {
		if depth == 1 {
			for _, r := range key {
				if r != '_' && (r < 'a' || r > 'z') {
					return false
				}
			}
		}
		return true
	}) {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		return false
	}
	for _, field := range fields {
		if string(field) == "null" {
			return false
		}
	}
	return (fields["tool_guidance"] == nil || fields["tool_guidance_sections"] == nil) &&
		(fields["prompt_append"] == nil || fields["prompt_guidance"] == nil)
}

type SynthesisRequest struct {
	// Reserved identifies slots already occupied by verified workflow proposals.
	Reserved        int
	AgentID         string
	BaselineVersion int
	Baseline        json.RawMessage
	Generated       GeneratedGuidance `json:"-"`
	Policy          Policy
	Inputs          []json.RawMessage
	Friction        map[string]int
	// Only the authorized campaign's frozen aggregate may reach synthesis.
	BusinessFeedbackCount   int            `json:"-"`
	BusinessFeedbackReasons map[string]int `json:"-"`
	Rejections              []string
	ParetoFeedback          []ParetoFeedback
	// Generation is one-based. Iteration contains only training measurements
	// and static proposal checks from earlier generations of this campaign.
	Generation int
	Iteration  []TrainingFeedback
}

// TrainingFeedback is an internal projection for synthesis. A static
// rejection has no measured outcomes. A measurement carries no verdict.
type TrainingFeedback struct {
	Ordinal         int                  `json:"ordinal"`
	Change          string               `json:"change,omitempty"`
	InvalidProposal string               `json:"invalid_proposal,omitempty"`
	Measurement     *TrainingMeasurement `json:"measurement,omitempty"`
}

type TrainingMeasurement struct {
	K               int              `json:"k"`
	Cases           int              `json:"cases"`
	BaselinePass    float64          `json:"baseline_pass_hat_k"`
	CandidatePass   float64          `json:"candidate_pass_hat_k"`
	BaselineTokens  int64            `json:"baseline_tokens"`
	CandidateTokens int64            `json:"candidate_tokens"`
	BaselineP95MS   float64          `json:"baseline_p95_ms"`
	CandidateP95MS  float64          `json:"candidate_p95_ms"`
	Fixed           int              `json:"fixed_cases"`
	Regressed       int              `json:"regressed_cases"`
	StillFailing    int              `json:"still_failing_cases"`
	Samples         []TrainingSample `json:"samples,omitempty"`
}

// Index points into this request's numbered training observations. It is
// neither a source event reference nor an evaluation case identifier.
type TrainingSample struct {
	Index  int `json:"sample"`
	Before int `json:"baseline_failures"`
	After  int `json:"candidate_failures"`
	// Intermediate training turns only. Each pair is the number of failed
	// checks for the baseline and candidate respectively, never the oracle.
	TurnFailures map[int][2]int `json:"turn_failures,omitempty"`
	// Count trials with mismatches for each check independently. An
	// omitted check was not measured.
	ToolCallFailures *[2]int `json:"tool_call_failures,omitempty"`
	// Subset of tool failures with a premature request for a later stage.
	// Zero conveys no evidence that the required calls were completed.
	ToolOrderFailures       *[2]int `json:"tool_order_failures,omitempty"`
	BusinessStateFailures   *[2]int `json:"business_state_failures,omitempty"`
	BusinessEffectsFailures *[2]int `json:"business_effects_failures,omitempty"`
	FinalAnswerFailures     *[2]int `json:"final_answer_failures,omitempty"`
	EventDecisionFailures   *[2]int `json:"event_decision_failures,omitempty"`
	// In v4 every event has a count. Only expected and actually published
	// messages can fail the content check. A missed publication is separate.
	BriefingContentFailures *[2]int `json:"briefing_content_failures,omitempty"`
	JSONSchemaFailures      *[2]int `json:"json_schema_failures,omitempty"`
}

// ValidToolFailures checks the paired counts before they become feedback.
// A trial can contribute at most once to each of these nested measurements.
func (s TrainingSample) ValidToolFailures() bool {
	calls, order := s.ToolCallFailures, s.ToolOrderFailures
	state, effects := s.BusinessStateFailures, s.BusinessEffectsFailures
	if state != nil || effects != nil {
		if state == nil || effects == nil || order == nil {
			return false
		}
		for side, n := range [2]int{s.Before, s.After} {
			if state[side] < 0 || state[side] > n || effects[side] < 0 || effects[side] > n {
				return false
			}
		}
	}
	if calls == nil {
		return order == nil
	}
	if s.EventDecisionFailures != nil || calls[0] < 0 || calls[0] > s.Before || calls[1] < 0 || calls[1] > s.After {
		return false
	}
	return order == nil || order[0] >= 0 && order[0] <= calls[0] && order[1] >= 0 && order[1] <= calls[1]
}

// ValidBriefingFailures keeps the two event outcomes disjoint within each
// arm. A chat answer or tool check cannot provide evidence for a briefing.
func (s TrainingSample) ValidBriefingFailures() bool {
	decision, content := s.EventDecisionFailures, s.BriefingContentFailures
	if decision == nil {
		return content == nil
	}
	// In v4 even revealing the presence of a schema would identify an
	// expected publication. Its outcome already contributes to content.
	if content != nil && s.JSONSchemaFailures != nil || s.FinalAnswerFailures != nil ||
		s.ToolCallFailures != nil || s.ToolOrderFailures != nil || len(s.TurnFailures) != 0 {
		return false
	}
	for side, total := range [2]int{s.Before, s.After} {
		if decision[side] < 0 || decision[side] > total ||
			content != nil && (content[side] < 0 || content[side] > total-decision[side]) {
			return false
		}
	}
	return true
}

// ParetoFeedback exposes only aggregate training results and the candidate change.
type ParetoFeedback struct {
	MutationSummary  string  `json:"mutation_summary,omitempty"`
	TargetedPassRate float64 `json:"targeted_pass_rate"`
	Tokens           float64 `json:"tokens"`
	P95LatencyMS     float64 `json:"p95_latency_ms"`
	// Deprecated: fixed security controls are never synthesis inputs.
	SecurityBlockRate float64 `json:"-"`
}

type Synthesis struct {
	Diagnosis string
	Proposals []Proposal
}

type ArenaRequest struct {
	Generated                         GeneratedGuidance `json:"-"`
	FeedbackGate                      FeedbackGate      `json:"-"`
	ToolReplayPolicy                  ToolReplayPolicy  `json:"-"`
	TrainingPartition                 string            `json:"-"`
	AgentSuite                        *AgentSuite       `json:"-"`
	BaselineProof                     json.RawMessage   `json:"-"`
	CampaignID                        string
	Owner                             api.Scope
	AgentID                           string
	BaselineVersion, CandidateVersion int
	Baseline, Candidate               json.RawMessage
	Cases                             []json.RawMessage
	Policy                            Policy
}

type Scorecard struct {
	TargetedBaseline      float64         `json:"targeted_baseline"`
	TargetedCandidate     float64         `json:"targeted_eval_score"`
	AnchorBaseline        float64         `json:"anchor_baseline"`
	AnchorCandidate       float64         `json:"anchor_eval_score"`
	SecurityBlockRate     float64         `json:"security_block_rate"`
	TokenDeltaPct         float64         `json:"token_delta_pct"`
	LatencyDeltaPct       float64         `json:"latency_delta_pct"`
	CandidateTokens       float64         `json:"candidate_tokens"`
	CandidateP95LatencyMS float64         `json:"candidate_p95_latency_ms,omitempty"`
	Verdict               string          `json:"gate_verdict"`
	Reason                string          `json:"reason,omitempty"`
	ExecutionStatus       string          `json:"execution_status,omitempty"`
	ExecutionDigest       string          `json:"execution_digest,omitempty"`
	ExecutionCases        int             `json:"execution_cases,omitempty"`
	Evidence              json.RawMessage `json:"evidence,omitempty"`
}

type Candidate struct {
	Ordinal      int             `json:"ordinal"`
	Version      int             `json:"candidate_version,omitempty"`
	Blueprint    json.RawMessage `json:"-"`
	MutationDiff json.RawMessage `json:"mutation_diff,omitempty"`
	SkillDigests []string        `json:"synthesized_skill_digests,omitempty"`
	Score        *Scorecard      `json:"scorecard,omitempty"`
}

// CanaryTrial contains cohort totals and, after an explicit creator request,
// the owner's independent direct tasks. It contains no participant identifiers
// or evidence from other users.
type CanaryTrial struct {
	BusinessTraffic    bool                       `json:"business_traffic,omitempty"`
	EnrollmentClosedAt *time.Time                 `json:"enrollment_closed_at,omitempty"`
	Feedback           *ConversationFeedbackTrial `json:"feedback,omitempty"`
	Outcomes           *BusinessOutcomeTrial      `json:"outcomes,omitempty"`
	Briefings          *BriefingTrial             `json:"briefings,omitempty"`
	BaselineSessionID  string                     `json:"baseline_session_id,omitempty"`
	CandidateSessionID string                     `json:"candidate_session_id,omitempty"`
	BaselineRuns       int64                      `json:"baseline_runs"`
	CandidateRuns      int64                      `json:"candidate_runs"`
	Archived           bool                       `json:"archived,omitempty"`
	Deadline           *time.Time                 `json:"deadline,omitempty"`
}

// BusinessOutcomeTrial counts enrolled conversations when the pinned suite
// requires business state checks. The application owns the underlying ledger.
// Its terminal receipts may arrive before or after the chat projection.
type BusinessOutcomeTrial struct {
	Baseline  BusinessOutcomeCohort `json:"baseline"`
	Candidate BusinessOutcomeCohort `json:"candidate"`
}

// Each authorized enrollment contributes to at most one bucket. Failed
// includes terminal execution failures. Pending never enters a rate.
type BusinessOutcomeCohort struct {
	Succeeded    int64 `json:"succeeded"`
	Failed       int64 `json:"failed"`
	Duplicate    int64 `json:"duplicate"`
	Unintended   int64 `json:"unintended"`
	HumanHandoff int64 `json:"human_handoff"`
	Pending      int64 `json:"pending"`
}

// ConversationFeedbackTrial contains only projected negative votes for live
// business traffic. The denominators are the corresponding trial run counts.
// The admission snapshot in Campaign.BusinessFeedbackReasons stays fixed.
type ConversationFeedbackTrial struct {
	Baseline  ConversationFeedbackCohort `json:"baseline"`
	Candidate ConversationFeedbackCohort `json:"candidate"`
}

// A run can contribute to at most one bucket. Unclassified means a negative
// vote without a reason. Runs without a vote contribute to no bucket.
type ConversationFeedbackCohort struct {
	IncorrectAnswer int64 `json:"incorrect_answer"`
	WrongTool       int64 `json:"wrong_tool"`
	MissedContext   int64 `json:"missed_context"`
	IncompleteTask  int64 `json:"incomplete_task"`
	SlowResponse    int64 `json:"slow_response"`
	Unclassified    int64 `json:"unclassified"`
}

// BriefingTrial is projected only for a business campaign whose pinned
// creator suite tests event decisions. No room, reviewer or event is exposed.
type BriefingTrial struct {
	RequiresPublish  bool           `json:"requires_publish"`
	RequiresSuppress bool           `json:"requires_suppress"`
	Baseline         BriefingCohort `json:"baseline"`
	Candidate        BriefingCohort `json:"candidate"`
}

// Positive means a notification should have been published. Pending and
// failed runs are not reviewed decisions and cannot satisfy sample minima.
type BriefingCohort struct {
	// Only true positives have an expected body. A missing verdict is
	// neither a positive label nor a second decision.
	ContentCorrect   int64 `json:"content_correct,omitempty"`
	ContentIncorrect int64 `json:"content_incorrect,omitempty"`
	Pending          int64 `json:"pending"`
	Failed           int64 `json:"failed"`
	TruePositives    int64 `json:"true_positives"`
	FalsePositives   int64 `json:"false_positives"`
	TrueNegatives    int64 `json:"true_negatives"`
	FalseNegatives   int64 `json:"false_negatives"`
}

type Campaign struct {
	History                 *CampaignHistory `json:"history,omitempty"`
	FeedbackGate            FeedbackGate     `json:"-"`
	ToolReplayPolicy        ToolReplayPolicy `json:"-"`
	TrainingPartition       string           `json:"-"`
	AgentSuite              *AgentSuiteRef   `json:"agent_suite,omitempty"`
	BusinessFeedbackCount   int              `json:"business_feedback_count"`
	BusinessFeedbackReasons map[string]int   `json:"business_feedback_reasons,omitempty"`
	ID                      string           `json:"campaign_id"`
	AgentID                 string           `json:"agent_id"`
	BaselineVersion         int              `json:"baseline_version"`
	Winner                  int              `json:"winning_version,omitempty"`
	Status                  string           `json:"rollout_status"`
	Policy                  Policy           `json:"policy"`
	CaseIDs                 []string         `json:"harvested_case_ids,omitempty"`
	Diagnosis               string           `json:"diagnosis_summary,omitempty"`
	Reason                  string           `json:"reason,omitempty"`
	Candidates              []Candidate      `json:"candidates,omitempty"`
	Trial                   *CanaryTrial     `json:"trial,omitempty"`
	CreatedAt               time.Time        `json:"created_at"`
	UpdatedAt               time.Time        `json:"updated_at"`
}

// A lease and its evidence are internal. Public campaign responses contain only the scorecard and reviewed diff.
type Lease struct {
	AgentSuite *AgentSuite       `json:"-"`
	Generated  GeneratedGuidance `json:"-"`
	Campaign   Campaign
	Owner      api.Scope
	Worker     string
	Epoch      int64
	Baseline   json.RawMessage
	Signals    []Signal
	Cases      []json.RawMessage
	Rejections []string
}

type Control interface {
	List(context.Context, api.Scope, string) ([]Campaign, error)
	Trigger(context.Context, api.Scope, string, string) (Campaign, error)
	Decide(context.Context, api.Scope, string, string, string) (Campaign, error)
}

type PolicyControl interface {
	GetPolicy(context.Context, api.Scope, string) (Policy, error)
	ConfigurePolicy(context.Context, api.Scope, string, Policy) (Policy, error)
}

// Store mutations verify the database lease at commit. SaveProposals allocates
// immutable versions and appends the next generation in one transaction. Complete
// selects a previously scored winner and checks the current baseline/policy.
type Store interface {
	Control
	Claim(context.Context, string, time.Duration) (*Lease, error)
	Renew(context.Context, Lease, time.Duration) error
	SaveEvidence(context.Context, Lease, []json.RawMessage) error
	SaveProposals(context.Context, Lease, string, []Proposal) ([]Candidate, error)
	Score(context.Context, Lease, int, Scorecard) error
	Complete(context.Context, Lease, int) (Campaign, error)
	Fail(context.Context, Lease, string) error
	Watch(context.Context) (int, error)
}
