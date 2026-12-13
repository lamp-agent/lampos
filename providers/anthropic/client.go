// Package anthropic adapts the Anthropic Messages API to lamp's chat contract.
package anthropic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

const apiVersion = "2023-06-01"

type Client struct {
	endpoint model.Endpoint
	url      string
	http     *http.Client
	slots    chan struct{}
	key      func(string) string
}

func New(e model.Endpoint, client *http.Client, lookup func(string) string) (*Client, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	if e.Protocol != "anthropic" && e.Protocol != "anthropic-messages" {
		return nil, errors.New("expected Anthropic Messages endpoint")
	}
	base, err := model.VersionedURL(e.BaseURL, "v1")
	if err != nil {
		return nil, err
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	e.Pricing = e.Pricing.Clone()
	return &Client{e, base.JoinPath("messages").String(), model.EndpointClient(client), make(chan struct{}, e.MaxConcurrency), lookup}, nil
}

func (p *Client) request(ctx context.Context, body requestBody, read func(context.Context, io.Reader, time.Duration) error) error {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.endpoint.Timeout)
	defer cancel()
	if err := model.AcquireSlot(ctx, p.slots); err != nil {
		return err
	}
	defer func() { <-p.slots }()
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode Messages request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-version", apiVersion)
	if body.Thinking != nil && body.Thinking.Type == "enabled" && len(body.Tools) != 0 {
		req.Header.Set("anthropic-beta", "interleaved-thinking-2025-05-14")
	}
	if body.Stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	if env := p.endpoint.APIKeyEnv; env != "" {
		key := p.key(env)
		if key == "" {
			return fmt.Errorf("missing configured credential %s", env)
		}
		req.Header.Set("x-api-key", key)
	}
	var connected *time.Timer
	if limit := p.endpoint.ConnectTimeout; limit > 0 {
		dial, stop := context.WithCancelCause(ctx)
		defer stop(nil)
		connected = time.AfterFunc(limit, func() { stop(context.DeadlineExceeded) })
		defer connected.Stop()
		req = req.WithContext(httptrace.WithClientTrace(dial, &httptrace.ClientTrace{
			GotConn: func(httptrace.GotConnInfo) { connected.Stop() },
		}))
	}
	resp, err := p.http.Do(req)
	if connected != nil {
		connected.Stop()
	}
	if err != nil {
		if cause := context.Cause(req.Context()); cause != nil {
			return cause
		}
		return fault.Transport(api.TransportError{Cause: err})
	}
	defer resp.Body.Close()
	hint := retryAfter(resp.Header, time.Now())
	if resp.StatusCode/100 != 2 {
		return fault.UpstreamHTTP(resp.StatusCode, hint, nil)
	}
	err = read(req.Context(), resp.Body, hint)
	if cause := context.Cause(req.Context()); cause != nil {
		return cause
	}
	return err
}

func retryAfter(headers http.Header, now time.Time) time.Duration {
	if hint := api.ParseRetryAfter(headers.Get("Retry-After"), now); hint > 0 {
		return hint
	}
	var hint time.Duration
	for name, values := range headers {
		header := strings.ToLower(name)
		if !strings.HasPrefix(header, "anthropic-ratelimit-") || !strings.HasSuffix(header, "-reset") {
			continue
		}
		for _, value := range values {
			if reset, err := time.Parse(time.RFC3339Nano, value); err == nil {
				hint = max(hint, reset.Sub(now))
			}
		}
	}
	return hint
}

type wireError struct {
	Type string `json:"type"`
}

func streamFault(e wireError, hint time.Duration) error {
	switch e.Type {
	case "rate_limit_error":
		return fault.Limit(hint, nil)
	case "api_error", "overloaded_error", "timeout_error":
		return fault.UpstreamHTTP(http.StatusServiceUnavailable, hint, nil)
	default:
		return invalidReply("Anthropic returned a provider error")
	}
}

func invalidReply(message string) error {
	return fault.New(fault.InternalInvariant, errors.New(message))
}
