package pulse

import "testing"

func TestSnapshotRequiredScope(t *testing.T) {
	const base = "https://www.googleapis.com/auth/"
	const gmail, events, calendar = base + "gmail.readonly", base + "calendar.events.readonly", base + "calendar.readonly"
	for _, tc := range []struct {
		kind   string
		scopes []string
		want   string
	}{
		{SnapshotGmail, []string{gmail}, gmail},
		{SnapshotGmail, []string{calendar, gmail}, gmail},
		{SnapshotCalendar, []string{calendar}, calendar},
		{SnapshotCalendar, []string{events}, events},
		{SnapshotCalendar, []string{gmail, events, calendar}, events},
		{SnapshotCalendar, []string{calendar, events}, events},
		{SnapshotGmail, []string{events}, ""},
		{SnapshotCalendar, []string{gmail}, ""},
		{SnapshotGmail, []string{gmail, base + "gmail.send"}, ""},
		{SnapshotCalendar, []string{base + "calendar.events", calendar}, ""},
		{SnapshotGmail, []string{gmail, "openid"}, ""},
		{SnapshotGmail, []string{"gmail.readonly"}, ""},
		{SnapshotGmail, nil, ""},
		{"unknown", []string{gmail, events}, ""},
	} {
		if got := (Snapshot{Kind: tc.kind}).RequiredScope(tc.scopes); got != tc.want {
			t.Errorf("%s with %q gave %q, want %q", tc.kind, tc.scopes, got, tc.want)
		}
	}
}
