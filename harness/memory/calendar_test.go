package memory

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestMemoryCalendarBoundaries(t *testing.T) {
	for _, tc := range []struct{ period, zone, at, from, until string }{
		{"上周二", "Asia/Shanghai", "2026-01-04T16:01:00Z", "2025-12-30T00:00:00+08:00", "2025-12-31T00:00:00+08:00"},
		{"Last Tuesday", "UTC", "2026-01-09T12:00:00Z", "2025-12-30T00:00:00Z", "2025-12-31T00:00:00Z"},
		{"本周二", "Asia/Shanghai", "2026-01-04T15:59:00Z", "2025-12-30T00:00:00+08:00", "2025-12-31T00:00:00+08:00"},
		{"上周", "America/New_York", "2026-03-09T05:00:00Z", "2026-03-02T00:00:00-05:00", "2026-03-09T00:00:00-04:00"},
		{"本周", "America/New_York", "2026-11-01T20:00:00Z", "2026-10-26T00:00:00-04:00", "2026-11-02T00:00:00-05:00"},
		{"昨天", "America/New_York", "2026-03-09T05:00:00Z", "2026-03-08T00:00:00-05:00", "2026-03-09T00:00:00-04:00"},
		{"today", "America/New_York", "2026-11-01T23:00:00Z", "2026-11-01T00:00:00-04:00", "2026-11-02T00:00:00-05:00"},
		{"今天", "America/Sao_Paulo", "2018-11-04T17:00:00Z", "2018-11-04T01:00:00-02:00", "2018-11-05T00:00:00-02:00"},
		{"today", "America/Havana", "2020-11-01T12:00:00Z", "2020-11-01T00:00:00-04:00", "2020-11-02T00:00:00-05:00"},
		{"yesterday", "Asia/Kathmandu", "2024-03-01T01:00:00Z", "2024-02-29T00:00:00+05:45", "2024-03-01T00:00:00+05:45"},
	} {
		t.Run(tc.period+"/"+tc.zone, func(t *testing.T) {
			now, err := time.Parse(time.RFC3339, tc.at)
			if err != nil {
				t.Fatal(err)
			}
			window, err := ResolveRelativeRange("evidence", tc.period, tc.zone, now)
			if err != nil || window.Axis != "evidence" || window.From.Format(time.RFC3339) != tc.from || window.Until.Format(time.RFC3339) != tc.until {
				t.Fatalf("got %+v (%v), want [%s,%s)", window, err, tc.from, tc.until)
			}
		})
	}
	// Samoa skipped Friday 2011-12-30. Do not silently return another day.
	anchor := time.Date(2011, 12, 31, 0, 0, 0, 0, time.UTC)
	if _, err := ResolveRelativeRange("valid", "yesterday", "Pacific/Apia", anchor); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("accepted a skipped date: %v", err)
	}
}
