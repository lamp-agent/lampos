package pulse

const (
	SnapshotCalendarPrep       = "google_calendar_prep"
	SnapshotCalendar           = "google_calendar_next_24h"
	SnapshotGmail              = "gmail_unread_counts"
	PauseConnectionUnavailable = "CONNECTION_UNAVAILABLE"
)

// Snapshot binds a fixed read to a read-only credential. Calendar prep may
// also pin a separate foreground-only connection for a later owner approval.
type Snapshot struct {
	Kind             string `json:"kind"`
	ConnectionID     string `json:"connection_id"`
	PrepConnectionID string `json:"prep_connection_id,omitempty"`
}

// RequiredScope returns a granted scope for the requested read, preferring
// the narrower Calendar grant. Any unrelated scope disqualifies the token.
func (s Snapshot) RequiredScope(scopes []string) string {
	const (
		gmail    = "https://www.googleapis.com/auth/gmail.readonly"
		events   = "https://www.googleapis.com/auth/calendar.events.readonly"
		calendar = "https://www.googleapis.com/auth/calendar.readonly"
	)
	if s.Kind == SnapshotCalendarPrep {
		if len(scopes) == 1 && scopes[0] == calendar {
			return calendar
		}
		return ""
	}
	var granted string
	for _, scope := range scopes {
		switch scope {
		case gmail:
			if s.Kind == SnapshotGmail {
				granted = scope
			}
		case events, calendar:
			if s.Kind == SnapshotCalendar && (scope == events || granted == "") {
				granted = scope
			}
		default:
			return ""
		}
	}
	return granted
}

// CalendarWriteScope requires exactly two scopes: primary-calendar identity
// verification and permission to create the private block on that calendar.
func CalendarWriteScope(scopes []string) string {
	const base = "https://www.googleapis.com/auth/calendar."
	if len(scopes) != 2 {
		return ""
	}
	a, b := scopes[0], scopes[1]
	if b == base+"readonly" {
		a, b = b, a
	}
	if a == base+"readonly" && (b == base+"events.owned" || b == base+"events") {
		return b
	}
	return ""
}
