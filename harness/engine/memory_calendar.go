package engine

import (
	"context"
	"strings"
	"time"
	_ "time/tzdata" // Keep the standalone binary independent of the host's IANA database.

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type relativeMemoryRange struct {
	Axis     string `json:"axis"`
	Period   string `json:"period"`
	Timezone string `json:"timezone"`
}

func memoryReferenceTime(ctx context.Context) time.Time {
	// A recovered run must still interpret "yesterday" as it did before
	// takeover. Only the authenticated dispatch can supply a run clock.
	if permit, ok := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization); ok && !permit.run.CreatedAt.IsZero() {
		return permit.run.CreatedAt
	}
	return time.Now()
}

func (r relativeMemoryRange) resolve(now time.Time) (*harness.MemoryRange, error) {
	// Require an explicit geographic zone or UTC. Local depends on the host,
	// and bare abbreviations such as CST are ambiguous across countries.
	if now.IsZero() || len(r.Period) > 64 || len(r.Timezone) > 64 ||
		(r.Timezone != "UTC" && !strings.Contains(r.Timezone, "/")) ||
		strings.HasPrefix(r.Timezone, "right/") || strings.HasPrefix(r.Timezone, "posix/") {
		return nil, api.ErrInvalid
	}
	loc, err := time.LoadLocation(r.Timezone)
	if err != nil {
		return nil, api.ErrInvalid
	}
	local := now.In(loc)
	delta, days, ok := memoryPeriod(r.Period, local.Weekday())
	if !ok {
		return nil, api.ErrInvalid
	}
	// Calculate calendar dates independently of UTC offsets. A pair of
	// consecutive local dates need not be 24 elapsed hours apart.
	y, m, d := local.Date()
	first := time.Date(y, m, d+delta, 0, 0, 0, 0, time.UTC)
	window := &harness.MemoryRange{
		Axis:  r.Axis,
		From:  memoryDayBoundary(first, loc),
		Until: memoryDayBoundary(first.AddDate(0, 0, days), loc),
	}
	if !window.Valid() {
		return nil, api.ErrInvalid
	}
	return window, nil
}

// memoryPeriod accepts only whole phrases. "last" and "上" refer to the
// previous Monday–Sunday week, even if this week's weekday has passed.
func memoryPeriod(period string, weekday time.Weekday) (offset, length int, ok bool) {
	phrase := strings.ToLower(strings.Join(strings.Fields(period), " "))
	monday := -((int(weekday) + 6) % 7)
	switch phrase {
	case "today", "今天", "今日":
		return 0, 1, true
	case "yesterday", "昨天", "昨日":
		return -1, 1, true
	case "last week", "上周", "上星期":
		return monday - 7, 7, true
	case "this week", "本周", "这周", "本星期", "这星期":
		return monday, 7, true
	case "上周天", "上星期天":
		return monday - 1, 1, true
	case "本周天", "这周天", "本星期天", "这星期天":
		return monday + 6, 1, true
	}
	for i, suffix := range []string{"一", "二", "三", "四", "五", "六", "日"} {
		name := strings.ToLower(time.Weekday((i + 1) % 7).String())
		switch phrase {
		case "last " + name, "上周" + suffix, "上星期" + suffix:
			return monday - 7 + i, 1, true
		case "this " + name, "本周" + suffix, "这周" + suffix, "本星期" + suffix, "这星期" + suffix:
			return monday + i, 1, true
		}
	}
	return 0, 0, false
}

// Find the earliest instant at or after a nominal civil midnight. Some
// zones skip midnight or repeat it. Walk the enclosing constant-offset
// intervals in order, including across a skipped calendar date.
func memoryDayBoundary(day time.Time, loc *time.Location) time.Time {
	cursor := day.Add(-24 * time.Hour).In(loc)
	for cursor.Before(day.Add(24 * time.Hour)) {
		_, offset := cursor.Zone()
		_, next := cursor.ZoneBounds()
		start := day.Add(-time.Duration(offset) * time.Second).In(loc)
		if start.Before(cursor) {
			start = cursor
		}
		if next.IsZero() || start.Before(next) {
			return start
		}
		if !next.After(cursor) {
			break
		}
		cursor = next
	}
	return time.Time{}
}
