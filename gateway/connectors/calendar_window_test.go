package connectors

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestCalendarPrepInstanceIsolation(t *testing.T) {
	e := calendarEvent{ID: "first", Series: "weekly", Status: "confirmed", Original: snapshotTime{DateTime: "2027-04-19T09:00:00+02:00"},
		Start: snapshotTime{DateTime: "2027-04-19T07:30:00Z"}, End: snapshotTime{DateTime: "2027-04-19T08:00:00Z"}}
	slot := func(cal string) calendarSlot {
		t.Helper()
		item, err := e.slot(cal)
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	a := slot("a")
	if !a.eligible || slot("b").key == a.key {
		t.Fatal("cross-calendar collision")
	}
	e.Original.DateTime = "2027-04-19T07:00:00Z"
	e.Start.DateTime = "2027-04-19T07:00:00Z"
	e.ID = "other"
	if slot("a").key != a.key {
		t.Fatal("same recurrence got a different identity")
	}
	e.Original.DateTime = "2027-04-26T07:00:00Z"
	if slot("a").key == a.key {
		t.Fatal("mixed recurrence instances")
	}
	e.Series = ""
	e.ID = "first"
	if slot("a").key == a.key {
		t.Fatal("mixed single and recurring events")
	}
	e.Status = "tentative"
	if slot("a").eligible {
		t.Fatal("tentative meeting eligible")
	}
	e.Status = "confirmed"
	e.Properties.Private = map[string]string{"lamp_prep": "block"}
	if slot("a").eligible {
		t.Fatal("generated a prep for an existing prep")
	}
	draft := api.CalendarPrepDraft{Start: a.start, PrepStart: a.start.Add(-api.PrepDuration), PrepEnd: a.start}
	if !freePreparation(draft, a.key, []calendarSlot{a}) || freePreparation(draft, a.key, nil) {
		t.Fatal("source meeting missing or misidentified")
	}
	e.Series = "weekly"
	e.Original.DateTime = "2027-04-19T07:00:00Z"
	e.Properties.Private = nil
	if freePreparation(draft, a.key, []calendarSlot{slot("a")}) {
		t.Fatal("meeting moved again")
	}
	if freePreparation(draft, a.key, []calendarSlot{a, {busy: true, allDay: true}}) {
		t.Fatal("ignored all-day conflict")
	}
	if !freePreparation(draft, a.key, []calendarSlot{a, {busy: true, end: draft.PrepStart}}) {
		t.Fatal("back-to-back event treated as overlap")
	}
}

type prepTransport func(*http.Request) (*http.Response, error)

func (f prepTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCalendarPrepAllDayBoundaries(t *testing.T) {
	const response = `{"timeZone":"America/New_York","items":[
		{"id":"busy","status":"confirmed","start":{"date":"2026-03-08"},"end":{"date":"2026-03-09"}},
		{"id":"too-soon","status":"confirmed","start":{"dateTime":"2026-03-09T04:10:00Z"},"end":{"dateTime":"2026-03-09T04:15:00Z"}},
		{"id":"clear","status":"confirmed","start":{"dateTime":"2026-03-09T04:30:00Z"},"end":{"dateTime":"2026-03-09T05:00:00Z"}}
	]}`
	sender := Tools{providers: map[string]connectorProvider{"google": {ConnectorOAuthConfig: ConnectorOAuthConfig{Provider: "google", BaseURL: "https://www.googleapis.com"}}}}
	sender.client = &http.Client{Transport: prepTransport(func(r *http.Request) (*http.Response, error) {
		if !strings.Contains(r.URL.Query().Get("fields"), "timeZone") {
			t.Fatal("missing calendar zone")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(response)), Request: r}, nil
	})}
	from := time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC)
	slots, err := sender.calendarWindow(t.Context(), []byte("fixture-token"), "one", from, from.Add(24*time.Hour), func() error { return nil })
	if err != nil || len(slots) != 3 {
		t.Fatalf("calendar window: %v", err)
	}
	if slots[0].end.Sub(slots[0].start) != 23*time.Hour || slots[1].available(slots) || !slots[2].available(slots) {
		t.Fatal("all-day conflict used a UTC date or a fixed 24-hour day")
	}
}

func TestCalendarPrepIncompleteEvidence(t *testing.T) {
	sender := Tools{providers: map[string]connectorProvider{"google": {ConnectorOAuthConfig: ConnectorOAuthConfig{Provider: "google", BaseURL: "https://www.googleapis.com"}}}}
	for _, bad := range []string{
		`{"items":[],"nextPageToken":"repeat"}`,
		`{"items":null}`,
		`{"items":[{"id":"unknown-zone","status":"confirmed","start":{"date":"2027-04-19"},"end":{"date":"2027-04-20"}}]}`,
		`{"items":[{"id":"event","status":"confirmed","start":{"dateTime":"invalid"}}]}`,
		`{"items":[{"status":"unknown"}]}`,
	} {
		calls := 0
		sender.client = &http.Client{Transport: prepTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(bad)), Request: r}, nil
		})}
		now := time.Now()
		items, err := sender.calendarWindow(t.Context(), []byte("fixture-token"), "calendar", now, now.Add(time.Hour), func() error { return nil })
		if err == nil || items != nil || calls == 0 || calls > 2 {
			t.Fatalf("incomplete evidence accepted or retried: %s", bad)
		}
	}
	sender.client = &http.Client{Transport: prepTransport(func(r *http.Request) (*http.Response, error) {
		t.Fatal("revocation did not fence request")
		return nil, api.ErrForbidden
	})}
	if _, err := sender.calendarIdentity(context.Background(), []byte("fixture-token"), api.Scope{}, func() error { return api.ErrForbidden }); err != api.ErrForbidden {
		t.Fatal("guard ignored")
	}
}
