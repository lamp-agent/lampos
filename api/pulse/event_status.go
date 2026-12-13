package pulse

import (
	"context"
	"regexp"
)

// EventStatusQuery carries the Agent bound to the managed app by Gateway.
// The caller supplies the external event ID and may explicitly request
// review availability. Preserve the original receipt shape by default.
type EventStatusQuery struct {
	AgentID         string `json:"agent_id"`
	ExternalEventID string `json:"external_event_id"`
	IncludeReview   bool   `json:"include_review,omitempty"`
}

// EventStatus is a receipt projection. CANCELED with no RunID means the
// subscription discarded a pending event before it could join a batch.
type EventStatus struct {
	Status      string `json:"status"`
	RunID       string `json:"run_id,omitempty"`
	BatchSize   int    `json:"batch_size,omitempty"`
	ReviewState string `json:"review_state,omitempty"`
}

// ReviewState describes the batch, never a vote, cohort or participant.
// OPEN is advisory. The write transaction rechecks the current window.
const (
	ReviewOpen       = "OPEN"
	ReviewRecorded   = "REVIEWED"
	ReviewClosed     = "CLOSED"
	ReviewIneligible = "INELIGIBLE"
)

func (s EventStatus) hasDecision() bool {
	return s.Status == "COMPLETED" || s.Status == "COMPLETED_SUPPRESSED"
}

// ValidFor prevents a partial rollout from silently treating a legacy
// receipt as a negative eligibility decision or leaking an unsolicited field.
func (s EventStatus) ValidFor(q EventStatusQuery) bool {
	return s.Valid() && (s.ReviewState != "") == (q.IncludeReview && s.hasDecision())
}

var eventRunID = regexp.MustCompile(`^[[:xdigit:]]{8}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{12}$`)

func (s EventStatus) Valid() bool {
	switch s.ReviewState {
	case "":
	case ReviewOpen, ReviewRecorded, ReviewClosed, ReviewIneligible:
		if !s.hasDecision() {
			return false
		}
	default:
		return false
	}
	if s.RunID == "" {
		return s.BatchSize == 0 && (s.Status == "BUFFERED" || s.Status == "CANCELED")
	}
	if s.BatchSize < 1 || s.BatchSize > 32 || !eventRunID.MatchString(s.RunID) {
		return false
	}
	switch s.Status {
	case "QUEUED", "RUNNING", "WAITING_REMOTE_JOB", "WAITING_SUBAGENTS", "WAITING_TIMER", "WAITING_USER_INPUT", "WAITING_APPROVAL",
		"COMPLETED", "COMPLETED_SUPPRESSED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL":
		return true
	}
	return false
}

// EventStatusReader is available only on schedulers with durable receipts.
type EventStatusReader interface {
	EventStatus(context.Context, Caller, string, EventStatusQuery) (EventStatus, error)
}
