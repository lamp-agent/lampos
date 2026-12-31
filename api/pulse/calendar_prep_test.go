package pulse

import "testing"

func TestCalendarPrepSeparateReadAndWriteScopes(t *testing.T) {
	const base = "https://www.googleapis.com/auth/calendar."
	const read, own, events = base + "readonly", base + "events.owned", base + "events"
	watch := Snapshot{Kind: SnapshotCalendarPrep}
	if watch.RequiredScope([]string{read}) != read || watch.RequiredScope([]string{read, own}) != "" ||
		watch.RequiredScope([]string{base + "events.readonly"}) != "" {
		t.Fatal("background reader must only be able to read and identify the calendar")
	}
	if CalendarWriteScope([]string{read, own}) != own || CalendarWriteScope([]string{events, read}) != events {
		t.Fatal("reader and writer on one attended connection")
	}
	for _, scopes := range [][]string{nil, {own}, {read}, {read, own, events}, {read, read}, {read, "https://www.googleapis.com/auth/calendar"}} {
		if CalendarWriteScope(scopes) != "" {
			t.Fatal("unexpected grant", scopes)
		}
	}
}
