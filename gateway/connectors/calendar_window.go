package connectors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const primaryCalendar = "/calendar/v3/calendars/primary"
const calendarEvents = primaryCalendar + "/events"

// Titles, descriptions, attendees and conferencing data never enter the scan.
type calendarEvent struct {
	ID           string       `json:"id"`
	Status       string       `json:"status"`
	Series       string       `json:"recurringEventId"`
	Original     snapshotTime `json:"originalStartTime"`
	Start        snapshotTime `json:"start"`
	End          snapshotTime `json:"end"`
	Transparency string       `json:"transparency"`
	Type         string       `json:"eventType"`
	Properties   struct {
		Private map[string]string `json:"private"`
	} `json:"extendedProperties"`
}

type calendarSlot struct {
	key                    string
	start, end             time.Time
	busy, eligible, allDay bool
}

func calendarDigest(parts ...string) string {
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (e calendarEvent) slot(calendar string) (calendarSlot, error) {
	var slot calendarSlot
	if e.Status == "cancelled" {
		return slot, nil
	}
	if (e.Status != "confirmed" && e.Status != "tentative") || e.ID == "" || len(e.ID) > 1024 {
		return slot, api.ErrInvalid
	}
	_, start, err := e.Start.parse()
	if err != nil || start.IsZero() {
		return slot, api.ErrInvalid
	}
	_, end, err := e.End.parse()
	if err != nil || !end.After(start) || (e.Start.Date != "") != (e.End.Date != "") {
		return slot, api.ErrInvalid
	}
	slot.start, slot.end = start.UTC(), end.UTC()
	slot.busy = e.Transparency != "transparent"
	slot.allDay = e.Start.Date != ""
	slot.eligible = e.Status == "confirmed" && !slot.allDay && slot.busy && (e.Type == "" || e.Type == "default") &&
		e.Properties.Private["lamp_prep"] == ""
	if e.Series != "" {
		_, original, err := e.Original.parse()
		if err != nil || original.IsZero() || len(e.Series) > 1024 {
			return slot, api.ErrInvalid
		}
		slot.key = calendarDigest(calendar, "series", e.Series, original.UTC().Format(time.RFC3339Nano), e.Original.Date)
	} else {
		slot.key = calendarDigest(calendar, "single", e.ID)
	}
	return slot, nil
}

func (c *Tools) calendarRead(ctx context.Context, token []byte, path string, query url.Values, guard func() error, out any) error {
	if err := guard(); err != nil {
		return err
	}
	raw, err := c.send(ctx, connectorTool{provider: "google", effect: api.ReadOnly}, connectorGet(path, query), token)
	if err != nil {
		return err
	}
	defer clear(raw)
	if json.Unmarshal(raw, out) != nil {
		return api.ErrInvalid
	}
	return nil
}

func (c *Tools) calendarIdentity(ctx context.Context, token []byte, owner api.Scope, guard func() error) (string, error) {
	var primary struct {
		ID string `json:"id"`
	}
	if err := c.calendarRead(ctx, token, primaryCalendar, url.Values{"fields": {"id"}}, guard, &primary); err != nil {
		return "", err
	}
	if primary.ID == "" || len(primary.ID) > 1024 {
		return "", api.ErrInvalid
	}
	return calendarDigest(owner.TenantID, owner.UserID, primary.ID), nil
}

// Follow only page tokens, never provider-supplied URLs. Incomplete scans,
// malformed slots and overlapping pages fail closed without advancing state.
func (c *Tools) calendarWindow(ctx context.Context, token []byte, id string, from, until time.Time, guard func() error) ([]calendarSlot, error) {
	q := url.Values{"timeMin": {from.UTC().Format(time.RFC3339)}, "timeMax": {until.UTC().Format(time.RFC3339)},
		"singleEvents": {"true"}, "maxResults": {"100"}, "orderBy": {"startTime"},
		"fields": {"timeZone,nextPageToken,items(id,status,eventType,transparency,recurringEventId,originalStartTime(date,dateTime),start(date,dateTime),end(date,dateTime),extendedProperties/private)"}}
	var slots []calendarSlot
	seen, pages := map[string]bool{}, map[string]bool{}
	for page := 0; page < 5; page++ {
		var data struct {
			Items    []calendarEvent `json:"items"`
			Next     string          `json:"nextPageToken"`
			TimeZone string          `json:"timeZone"`
		}
		if err := c.calendarRead(ctx, token, calendarEvents, q, guard, &data); err != nil {
			return nil, err
		}
		if data.Items == nil || len(data.Items) > 100 {
			return nil, api.ErrInvalid
		}
		var zone *time.Location
		for _, event := range data.Items {
			slot, err := event.slot(id)
			if err != nil || seen[slot.key] {
				return nil, api.ErrInvalid
			}
			if slot.key == "" {
				continue
			}
			if slot.busy && slot.allDay {
				// An all-day event can fall on the *next* local day of a
				// rolling scan. Never infer midnight from the server's zone.
				if zone == nil {
					zone, err = calendarZone(data.TimeZone)
					if err != nil {
						return nil, err
					}
				}
				slot.start, slot.end = localDay(slot.start, zone), localDay(slot.end, zone)
			}
			seen[slot.key] = true
			slots = append(slots, slot)
		}
		if data.Next == "" {
			return slots, nil
		}
		if pages[data.Next] || len(data.Next) > 4096 {
			return nil, api.ErrInvalid
		}
		pages[data.Next] = true
		q.Set("pageToken", data.Next)
	}
	return nil, api.ErrInvalid
}

func calendarZone(name string) (*time.Location, error) {
	if name == "" || name == "Local" || len(name) > 128 {
		return nil, api.ErrInvalid
	}
	zone, err := time.LoadLocation(name)
	if err != nil {
		return nil, api.ErrInvalid
	}
	return zone, nil
}

func localDay(date time.Time, zone *time.Location) time.Time {
	year, month, day := date.Date()
	return time.Date(year, month, day, 0, 0, 0, 0, zone).UTC()
}

// The window is capped at 500 events. Reuse the exact same overlap check
// before proposing and immediately before a separately approved write.
func (s calendarSlot) available(slots []calendarSlot) bool {
	return freePreparation(api.CalendarPrepDraft{Start: s.start, PrepStart: s.start.Add(-api.PrepDuration), PrepEnd: s.start}, s.key, slots)
}

func freePreparation(d api.CalendarPrepDraft, key string, slots []calendarSlot) bool {
	return preparationBlocker(d, key, slots) == ""
}

// Count a conflict only when the exact meeting is still present. If it
// moved again or vanished, an unrelated busy slot cannot explain why.
func preparationBlocker(d api.CalendarPrepDraft, key string, slots []calendarSlot) string {
	found, busy := false, false
	for _, s := range slots {
		if s.key == key {
			found = s.eligible && s.start.Equal(d.Start)
			continue
		}
		if s.busy && (s.allDay && !s.end.After(s.start) || s.start.Before(d.PrepEnd) && s.end.After(d.PrepStart)) {
			busy = true
		}
	}
	if !found {
		return api.PrepStale
	}
	if busy {
		return api.PrepConflict
	}
	return ""
}
