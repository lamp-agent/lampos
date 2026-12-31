// Package pulse defines the authenticated time and event control plane.
package pulse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	Cron                 = "CRON"
	OneShot              = "ONE_SHOT_TIMER"
	EventStream          = "EVENT_STREAM"
	FireOnceNow          = "FIRE_ONCE_NOW"
	SkipMissed           = "SKIP_MISSED"
	ContextIsolated      = "ISOLATED"
	ContextSessionMemory = "SESSION_MEMORY"
)

var (
	ErrNotFound         = errors.New("trigger not found")
	ErrRevisionConflict = errors.New("trigger revision changed")
	ErrPendingEvents    = fmt.Errorf("trigger has unconsumed events: %w", api.ErrConflict)
	ErrBufferFull       = fmt.Errorf("trigger event buffer full: %w", api.ErrQuotaExceeded)
)

type LeaseFence struct {
	RunID        string `json:"run_id"`
	SessionID    string `json:"session_id"`
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
	Epoch        uint64 `json:"epoch"`
}

type Caller struct {
	// The Gateway requests the restricted event contract for creator apps.
	// Older Scheduler RPC readers reject this field instead of treating a
	// newly admitted app as an operator-managed integration.
	AnalysisOnly bool `json:"analysis_only,omitempty"`
	// Only Gateway sets one of these after validating a bound delivery.
	// Separate flags let older RPC readers reject unfamiliar feeds.
	GitHubWorkflow    bool `json:"github_workflow,omitempty"`
	GitHubPullRequest bool `json:"github_pull_request,omitempty"`
	// Attached to the authenticated Gateway RPC only, never a public Spec.
	CalendarCheck *CalendarPrepCheck `json:"calendar_check,omitempty"`
	Owner         api.Scope          `json:"owner"`
	ActorID       string             `json:"actor_id"`
	ActorType     string             `json:"actor_type"`
	Fence         *LeaseFence        `json:"fence,omitempty"`
}

type Spec struct {
	SessionID         string     `json:"session_id"`
	AgentID           string     `json:"agent_id"`
	Kind              string     `json:"kind"`
	Instruction       string     `json:"instruction"`
	Cron              string     `json:"cron,omitempty"`
	Timezone          string     `json:"timezone,omitempty"`
	MisfirePolicy     string     `json:"misfire_policy,omitempty"`
	MaxCatchupSeconds int        `json:"max_catchup_seconds,omitempty"`
	FireAt            *time.Time `json:"fire_at,omitempty"`
	CoalesceWindowMS  int        `json:"coalesce_window_ms,omitempty"`
	MaxBatchSize      int        `json:"max_batch_size,omitempty"`
	HMACSecretRef     string     `json:"hmac_secret_ref,omitempty"`
	ContextMode       string     `json:"context_mode,omitempty"`
	OperationID       string     `json:"operation_id,omitempty"`
	Snapshot          *Snapshot  `json:"snapshot,omitempty"`
}

type Trigger struct {
	Spec
	ID           string     `json:"id"`
	Status       string     `json:"status"`
	PauseReason  string     `json:"pause_reason,omitempty"`
	Revision     int64      `json:"revision"`
	SignedEvents bool       `json:"signed_events"`
	NextFireAt   *time.Time `json:"next_fire_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type Filter struct {
	SessionID string `json:"session_id,omitempty"`
	AgentID   string `json:"agent_id,omitempty"`
	Kind      string `json:"kind,omitempty"`
	After     string `json:"after,omitempty"`
	Limit     int    `json:"limit,omitempty"`
}

type Event struct {
	ExternalEventID string `json:"external_event_id"`
	// Optional compare-and-set for a producer pinned to a specific trigger.
	TriggerRevision int64           `json:"trigger_revision,omitempty"`
	Adapter         string          `json:"adapter,omitempty"`
	Payload         json.RawMessage `json:"payload"`
}

type Receipt struct {
	ExternalEventID string `json:"external_event_id"`
	Duplicate       bool   `json:"duplicate"`
}

type Control interface {
	Create(context.Context, Caller, Spec) (Trigger, error)
	Get(context.Context, Caller, string) (Trigger, error)
	List(context.Context, Caller, Filter) ([]Trigger, error)
	Update(context.Context, Caller, string, int64, Spec) (Trigger, error)
	Cancel(context.Context, Caller, string, int64) error
	Ingest(context.Context, Caller, string, []byte, string) (Receipt, error)
}
