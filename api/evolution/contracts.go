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

type SynthesisRequest struct {
	// Reserved identifies slots already occupied by verified workflow proposals.
	Reserved        int
	AgentID         string
	BaselineVersion int
	Baseline        json.RawMessage
	Policy          Policy
	Inputs          []json.RawMessage
	Friction        map[string]int
	Rejections      []string
	ParetoFeedback  []ParetoFeedback
}

// ParetoFeedback exposes only aggregate training results and the candidate change.
type ParetoFeedback struct {
	MutationSummary   string  `json:"mutation_summary,omitempty"`
	TargetedPassRate  float64 `json:"targeted_pass_rate"`
	Tokens            float64 `json:"tokens"`
	P95LatencyMS      float64 `json:"p95_latency_ms"`
	SecurityBlockRate float64 `json:"security_block_rate"`
}

type Synthesis struct {
	Diagnosis string
	Proposals []Proposal
}

type ArenaRequest struct {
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

type Campaign struct {
	ID              string      `json:"campaign_id"`
	AgentID         string      `json:"agent_id"`
	BaselineVersion int         `json:"baseline_version"`
	Winner          int         `json:"winning_version,omitempty"`
	Status          string      `json:"rollout_status"`
	Policy          Policy      `json:"policy"`
	CaseIDs         []string    `json:"harvested_case_ids,omitempty"`
	Diagnosis       string      `json:"diagnosis_summary,omitempty"`
	Reason          string      `json:"reason,omitempty"`
	Candidates      []Candidate `json:"candidates,omitempty"`
	CreatedAt       time.Time   `json:"created_at"`
	UpdatedAt       time.Time   `json:"updated_at"`
}

// A lease and its evidence are internal. Public campaign responses contain only the scorecard and reviewed diff.
type Lease struct {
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
