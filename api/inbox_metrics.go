package api

import "time"

// InboxMetrics groups personal inbox items by creation time. A nil rate
// means that the window contains no decisions or completed checks.
type InboxMetrics struct {
	WindowStart      time.Time `json:"window_start"`
	AsOf             time.Time `json:"as_of"`
	Proposed         int64     `json:"proposed"`
	Pending          int64     `json:"pending"`
	Approved         int64     `json:"approved"`
	Dismissed        int64     `json:"dismissed"`
	Expired          int64     `json:"expired"`
	InfoOnly         int64     `json:"info_only"`
	CalendarApproved int64     `json:"calendar_approved"`
	Queued           int64     `json:"queued"`
	Verified         int64     `json:"verified"`
	Stale            int64     `json:"stale"`
	Conflicts        int64     `json:"conflicts"`
	Uncertain        int64     `json:"uncertain"`
	Failed           int64     `json:"failed"`
	AdoptionRate     *float64  `json:"adoption_rate"`
	VerifiedRate     *float64  `json:"verified_rate"`
}
