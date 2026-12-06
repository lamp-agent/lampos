package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/fault"
)

func TestOrderedProviderFallbackAndWireFilters(t *testing.T) {
	const query = "private search text"
	var sequence atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch sequence.Add(1) {
		case 1:
			if r.URL.Path != "/search" || r.Method != "GET" || r.URL.Query().Get("time_range") != "month" || r.URL.Query().Get("categories") != "news" || r.URL.Query().Get("q") != query || r.Header.Get("Authorization") != "" {
				t.Error("incorrect SearXNG request")
			}
			w.WriteHeader(502)
		case 2:
			var q struct {
				Query      string
				Topic      string
				TimeRange  string `json:"time_range"`
				MaxResults int    `json:"max_results"`
			}
			if r.URL.Path != "/search" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer private-tavily" || json.NewDecoder(r.Body).Decode(&q) != nil || q.Query != query || q.Topic != "news" || q.TimeRange != "week" || q.MaxResults != 1 || r.URL.RawQuery != "" {
				t.Error("incorrect Tavily request")
			}
			w.WriteHeader(503)
		case 3:
			if r.URL.Path != "/res/v1/web/search" || r.Method != "GET" || r.Header.Get("X-Subscription-Token") != "private-brave" || r.Header.Get("Authorization") != "" || r.URL.Query().Get("freshness") != "pw" || r.URL.Query().Get("result_filter") != "news" {
				t.Error("incorrect Brave request")
			}
			fmt.Fprint(w, `{"news":{"results":[{"title":"Reported","url":"https://example.org/report","description":"primary source","page_age":"2026-01-02T00:00:00Z"}]}}`)
		default:
			t.Error("excess provider call")
		}
	}))
	defer srv.Close()
	getenv := func(k string) string {
		return map[string]string{"TAVILY": "private-tavily", "BRAVE": "private-brave"}[k]
	}
	var diagnostic bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&diagnostic, nil))
	c, err := NewChain([]Endpoint{{Protocol: "searxng", URL: srv.URL}, {Protocol: "tavily", URL: srv.URL, APIKeyEnv: "TAVILY"}, {Protocol: "brave", URL: srv.URL, APIKeyEnv: "BRAVE"}}, srv.Client(), getenv, log)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.Search(t.Context(), Request{Query: query, MaxResults: 1, TimeRange: "week", Topic: "news"})
	if err != nil || len(rows) != 1 || rows[0].Domain != "example.org" || rows[0].Snippet != "primary source" || rows[0].PublishedAt != "2026-01-02T00:00:00Z" {
		t.Fatal(rows, err)
	}
	if sequence.Load() != 3 || !strings.Contains(diagnostic.String(), `"status":502`) || strings.Contains(diagnostic.String(), "private") {
		t.Fatal("invalid fallback telemetry")
	}
}

func TestSearchCapacityStopsBeforeAlternative(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "11")
		http.Error(w, "private response", http.StatusTooManyRequests)
	}))
	defer s.Close()
	c, err := NewChain([]Endpoint{{Protocol: "searxng", URL: s.URL}, {Protocol: "searxng", URL: s.URL}}, s.Client(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.Search(t.Context(), Request{Query: "private query"})
	f := fault.Classify(err)
	if f == nil || f.Category() != fault.CapacityExhausted || f.Envelope("").RetryAfterSeconds != 11 || calls.Load() != 1 || len(rows) != 0 {
		t.Fatalf("calls=%d rows=%d err=%v", calls.Load(), len(rows), err)
	}
}

func TestLimitsAndSuccessfulEmptyResponses(t *testing.T) {
	var fixtures = []struct {
		protocol, topic, payload string
		empty                    bool
	}{
		{"brave", "general", `{"type":"search"}`, true},
		{"tavily", "news", `{"results":[]}`, true},
		{"searxng", "general", `{}`, false},
		{"brave", "general", `{}`, false},
	}
	for _, f := range fixtures {
		t.Run(f.protocol+"_"+f.topic, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, f.payload)
			}))
			defer s.Close()
			ep := Endpoint{Protocol: f.protocol, URL: s.URL}
			if f.protocol != "searxng" {
				ep.APIKeyEnv = "KEY"
			}
			c, err := NewChain([]Endpoint{ep, {Protocol: "mock"}}, s.Client(), func(string) string { return "local-test" }, nil)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := c.Search(t.Context(), Request{Query: "q", Topic: f.topic})
			if (err == nil) != f.empty || len(rows) != 0 {
				t.Fatal(rows, err)
			}
		})
	}
}

func TestTimeoutFallbackAndCallerCancellation(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer s.Close()
	client := *s.Client()
	client.Timeout = 25 * time.Millisecond
	c, err := NewChain([]Endpoint{{Protocol: "searxng", URL: s.URL}, {Protocol: "mock"}}, &client, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	q := Request{Query: "work"}
	if rows, err := c.Search(t.Context(), q); err != nil || len(rows) != 1 || rows[0].Domain != "example.org" {
		t.Fatal(rows, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Search(ctx, q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestProviderErrorsStayPrivate(t *testing.T) {
	var redirected atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	defer dst.Close()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, dst.URL, 307)
		case "/denied":
			http.Error(w, "sensitive-upstream-error", 403)
		case "/large":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, strings.Repeat("x", bodyLimit+1))
		}
	}))
	defer s.Close()
	for _, path := range []string{"/redirect", "/denied", "/large"} {
		c, err := NewChain([]Endpoint{{Protocol: "tavily", URL: s.URL + path, APIKeyEnv: "TOKEN"}, {Protocol: "mock"}}, s.Client(), func(string) string { return "secret-key" }, nil)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := c.Search(t.Context(), Request{Query: "sensitive-request"})
		if err == nil || len(rows) != 0 || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), s.URL) {
			t.Fatal("unsafe search error or incorrect fallback")
		}
	}
	if redirected.Load() != 0 {
		t.Fatal("search traversed redirect")
	}
}

func TestSearXNGWeekIsFilteredToSupportedWindow(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rows, err := parseResults("searxng", Request{TimeRange: "week"}, []byte(`{"results":[{"title":"recent","publishedDate":"2026-11-30T16:30:00Z"},{"title":"old","publishedDate":"2026-11-01T00:00:00Z"},{"title":"unknown"}]}`), now)
	if err != nil || len(rows) != 1 || rows[0].Title != "recent" {
		t.Fatal(rows, err)
	}
}
