package pulse

const (
	SnapshotCalendar = "google_calendar_next_24h"
	SnapshotGmail    = "gmail_unread_counts"
)

// Snapshot names a fixed read operation and a single OAuth account. Callers
// cannot supply a URL, query, write operation or credential.
type Snapshot struct {
	Kind         string `json:"kind"`
	ConnectionID string `json:"connection_id"`
}

// RequiredScope returns a granted scope for the requested read, preferring
// the narrower Calendar grant. Any unrelated scope disqualifies the token.
func (s Snapshot) RequiredScope(scopes []string) string {
	const (
		gmail    = "https://www.googleapis.com/auth/gmail.readonly"
		events   = "https://www.googleapis.com/auth/calendar.events.readonly"
		calendar = "https://www.googleapis.com/auth/calendar.readonly"
	)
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
