package api

import "time"

const (
	CalendarPrep = "calendar_prep"
	PrepQueued   = "QUEUED"
	PrepVerified = "VERIFIED"
	PrepStale    = "STALE"
	// PrepConflict is private execution evidence. The public status remains STALE.
	PrepConflict  = "SLOT_CONFLICT"
	PrepFailed    = "FAILED"
	PrepUncertain = "UNCERTAIN"
	PrepDuration  = 15 * time.Minute
)

// CalendarObservation is a private, complete poll. Keys are opaque digests,
// never provider identifiers or user-controlled titles and descriptions.
type CalendarObservation struct {
	Revision int64                `json:"revision"`
	FiredAt  time.Time            `json:"fired_at"`
	Calendar string               `json:"calendar"`
	Starts   map[string]time.Time `json:"starts"`
	// Only needed while committing. A busy prep slot must not erase the
	// baseline for detecting a later move to a free slot.
	Blocked map[string]bool `json:"-"`
}

// CalendarPrepDraft is the exact time range approved by the owner.
type CalendarPrepDraft struct {
	PreviousStart time.Time `json:"previous_start"`
	Start         time.Time `json:"start"`
	PrepStart     time.Time `json:"prep_start"`
	PrepEnd       time.Time `json:"prep_end"`
	ShiftMinutes  int       `json:"shift_minutes"`
}

// CalendarPrepBinding stays in the private inbox envelope alongside the
// reviewed preview. A model-supplied proposal can never set this binding.
type CalendarPrepBinding struct {
	TriggerID string `json:"trigger_id"`
	Revision  int64  `json:"revision"`
	Calendar  string `json:"calendar"`
	Instance  string `json:"instance"`
	BlockID   string `json:"block_id"`
	Attempted bool   `json:"attempted,omitempty"`
	Outcome   string `json:"outcome,omitempty"`
}
