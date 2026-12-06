package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

const bodyLimit = 1 << 20

type providerFailure struct {
	protocol, reason string
	status           int
	cause            error
}

func (e *providerFailure) Unwrap() error { return e.cause }

func (e *providerFailure) Error() string {
	if e.status != 0 {
		return fmt.Sprintf("search provider %s: HTTP %d", e.protocol, e.status)
	}
	return fmt.Sprintf("search provider %s: %s", e.protocol, e.reason)
}

func (c *Chain) call(ctx context.Context, b backend, r Request) ([]Result, error) {
	if b.protocol == "mock" {
		return fixture(r), nil
	}
	req, err := c.request(ctx, b, r)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, transportFailure(b.protocol, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		delay := api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		return nil, &providerFailure{b.protocol, "upstream_status", resp.StatusCode, fault.UpstreamHTTP(resp.StatusCode, delay, nil)}
	}
	mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" || resp.ContentLength > bodyLimit ||
		(resp.Header.Get("Content-Encoding") != "" && !strings.EqualFold(resp.Header.Get("Content-Encoding"), "identity")) {
		return nil, &providerFailure{protocol: b.protocol, reason: "invalid response headers"}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, bodyLimit+1))
	if err != nil {
		return nil, transportFailure(b.protocol, err)
	}
	if len(data) > bodyLimit {
		return nil, &providerFailure{protocol: b.protocol, reason: "response size limit exceeded"}
	}
	return parseResults(b.protocol, r, data, time.Now())
}

func transportFailure(protocol string, err error) error {
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		return &providerFailure{protocol: protocol, reason: "timeout", cause: fault.Transport(err)}
	}
	return &providerFailure{protocol: protocol, reason: "upstream unavailable", cause: fault.Transport(err)}
}

func (c *Chain) request(ctx context.Context, b backend, r Request) (*http.Request, error) {
	u := *b.url
	query := url.Values{}
	method := http.MethodGet
	var body io.Reader
	switch b.protocol {
	case "searxng":
		query.Set("q", r.Query)
		query.Set("format", "json")
		if r.Topic == "news" {
			query.Set("categories", "news")
		}
		if r.TimeRange == "week" {
			// SearXNG accepts day, month, and year. Limit this wider window to
			// seven days using each result's supplied publication timestamp.
			query.Set("time_range", "month")
		} else if r.TimeRange != "any" {
			query.Set("time_range", r.TimeRange)
		}
	case "brave":
		query.Set("q", r.Query)
		query.Set("count", strconv.Itoa(r.MaxResults))
		query.Set("text_decorations", "false")
		if r.Topic == "news" {
			query.Set("result_filter", "news")
		} else {
			query.Set("result_filter", "web")
		}
		if freshness := map[string]string{"day": "pd", "week": "pw", "month": "pm", "year": "py"}[r.TimeRange]; freshness != "" {
			query.Set("freshness", freshness)
		}
	case "tavily":
		method = http.MethodPost
		payload := map[string]any{"query": r.Query, "max_results": r.MaxResults, "topic": r.Topic, "include_published_date": true}
		if r.TimeRange != "any" {
			payload["time_range"] = r.TimeRange
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(raw)
	}
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, &providerFailure{protocol: b.protocol, reason: "invalid endpoint"}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	if b.keyEnv != "" {
		key := c.getenv(b.keyEnv)
		if key == "" || strings.ContainsAny(key, "\r\n") {
			return nil, &providerFailure{protocol: b.protocol, reason: "credential unavailable"}
		}
		if b.protocol == "tavily" {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+key)
		} else {
			req.Header.Set("X-Subscription-Token", key)
		}
	}
	return req, nil
}

type upstreamResult struct {
	Title       string  `json:"title"`
	URL         string  `json:"url"`
	Content     string  `json:"content"`
	Description string  `json:"description"`
	Score       float64 `json:"score"`
	SearDate    string  `json:"publishedDate"`
	TavilyDate  string  `json:"published_date"`
	BraveDate   string  `json:"page_age"`
}

func parseResults(protocol string, r Request, b []byte, now time.Time) ([]Result, error) {
	var reply struct {
		Type    string           `json:"type"`
		Results []upstreamResult `json:"results"`
		Web     *struct {
			Results []upstreamResult `json:"results"`
		} `json:"web"`
		News *struct {
			Results []upstreamResult `json:"results"`
		} `json:"news"`
	}
	invalid := &providerFailure{protocol: protocol, reason: "invalid search response"}
	if json.Unmarshal(b, &reply) != nil {
		return nil, invalid
	}
	rows := reply.Results
	if protocol == "brave" {
		section := reply.Web
		if r.Topic == "news" {
			section = reply.News
		}
		if section == nil {
			// The Brave response omits result categories with no hits.
			if reply.Type == "search" {
				return []Result{}, nil
			}
			return nil, invalid
		}
		rows = section.Results
	}
	if rows == nil {
		return nil, invalid
	}
	out := make([]Result, 0, min(len(rows), r.MaxResults))
	for _, row := range rows {
		content, date := row.Content, row.SearDate
		switch protocol {
		case "tavily":
			date = row.TavilyDate
		case "brave":
			content, date = row.Description, row.BraveDate
		}
		published := publicationTime(date)
		if protocol == "searxng" && r.TimeRange == "week" && (published.Before(now.AddDate(0, 0, -7)) || published.After(now)) {
			continue
		}
		result := Result{Title: row.Title, URL: row.URL, Snippet: content, Score: row.Score}
		if !published.IsZero() {
			result.PublishedAt = published.UTC().Format(time.RFC3339)
		}
		out = append(out, result)
	}
	return out, nil
}

func publicationTime(value string) time.Time {
	if value != "" {
		for _, layout := range []string{time.RFC3339, time.RFC1123, time.RFC1123Z, "2006-01-02 15:04:05Z07:00", "2006-01-02T15:04:05", time.DateOnly} {
			if v, err := time.Parse(layout, value); err == nil {
				return v
			}
		}
	}
	return time.Time{}
}
