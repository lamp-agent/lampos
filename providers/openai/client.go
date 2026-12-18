// Package openai adapts OpenAI-compatible Chat Completions and Embeddings HTTP endpoints.
package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	semconv "go.opentelemetry.io/otel/semconv/v1.38.0"
	"go.opentelemetry.io/otel/trace"
)

// Client shares one concurrency limit across requests to an endpoint.
type Client struct {
	endpoint model.Endpoint
	http     *http.Client
	slots    chan struct{}
	key      func(string) string
}

// New accepts a base URL including the version prefix, for example http://localhost:8000/v1.
// An Ollama origin without a path defaults to /v1.
func New(e model.Endpoint, client *http.Client, lookup func(string) string) (*Client, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	if e.Protocol != "openai-chat" && e.Protocol != "openai-embeddings" && e.Protocol != "ollama" && e.Protocol != "rerank" {
		return nil, errors.New("expected OpenAI HTTP endpoint")
	}
	if e.Protocol == "ollama" || e.Protocol == "rerank" {
		u, err := model.VersionedURL(e.BaseURL, "v1")
		if err != nil {
			return nil, err
		}
		e.BaseURL = u.String()
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	e.Pricing = e.Pricing.Clone()
	return &Client{e, model.EndpointClient(client), make(chan struct{}, e.MaxConcurrency), lookup}, nil
}

// HTTPError classifies an unsuccessful HTTP response. The upstream message is deliberately
// omitted from Error since it may contain input data, image URLs or model output.
type HTTPError struct {
	StatusCode int
	Code       string
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("model provider returned HTTP %d", e.StatusCode)
}

func (e *HTTPError) Retryable() bool {
	return fault.CanRetry(e)
}

func (e *HTTPError) Unwrap() error {
	return fault.UpstreamHTTP(e.StatusCode, e.RetryAfter, nil)
}

func statusError(resp *http.Response) *HTTPError {
	out := &HTTPError{StatusCode: resp.StatusCode}
	var envelope struct {
		Error struct {
			Code string
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&envelope); err == nil {
		out.Code = envelope.Error.Code
	}
	out.RetryAfter = openAIRetryAfter(resp.Header, time.Now())
	return out
}

func openAIRetryAfter(headers http.Header, now time.Time) time.Duration {
	if delay := api.ParseRetryAfter(strings.TrimSpace(headers.Get("Retry-After")), now); delay > 0 {
		return delay
	}
	var delay time.Duration
	for _, pool := range []string{"requests", "tokens"} {
		if remaining, err := strconv.ParseInt(headers.Get("X-Ratelimit-Remaining-"+pool), 10, 64); err == nil && remaining > 0 {
			continue
		}
		value := strings.TrimSpace(headers.Get("X-Ratelimit-Reset-" + pool))
		if d, err := time.ParseDuration(value); err == nil {
			delay = max(delay, d)
		} else if reset, err := time.Parse(time.RFC3339, value); err == nil {
			delay = max(delay, reset.Sub(now))
		} else {
			delay = max(delay, api.ParseRetryAfter(value, now))
		}
	}
	return delay
}

// A truncated success body may already contain generated output or a usage
// receipt. Only a transport failure before its first byte allows a replay.
func decodeReply(r io.Reader, out any) error {
	buffer := bufio.NewReader(r)
	if _, err := buffer.Peek(1); err != nil {
		return fault.Transport(err)
	}
	if err := json.NewDecoder(buffer).Decode(out); err != nil {
		return fault.New(fault.InternalInvariant, err)
	}
	return nil
}

func (p *Client) request(ctx context.Context, protocol, path string, body any, read func(context.Context, io.Reader) error) error {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return err
	}
	if p.endpoint.Protocol != protocol && !(p.endpoint.Protocol == "ollama" && protocol == "openai-chat") {
		return fmt.Errorf("endpoint does not implement %s", protocol)
	}
	ctx, cancel := context.WithTimeout(ctx, p.endpoint.Timeout)
	defer cancel()
	if err := model.AcquireSlot(ctx, p.slots); err != nil {
		return err
	}
	defer func() { <-p.slots }()

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.endpoint.BaseURL, "/")+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if env := p.endpoint.APIKeyEnv; env != "" {
		secret := p.key(env)
		if secret == "" {
			return fmt.Errorf("missing configured credential %s", env)
		}
		req.Header.Set("Authorization", "Bearer "+secret)
	}

	// The connector budget includes transport queueing, DNS, TCP and TLS. A
	// reused connection completes it immediately via the same GotConn hook.
	var connected *time.Timer
	if limit := p.endpoint.ConnectTimeout; limit > 0 {
		dial, stop := context.WithCancelCause(req.Context())
		defer stop(nil)
		connected = time.AfterFunc(limit, func() { stop(context.DeadlineExceeded) })
		defer connected.Stop()
		req = req.WithContext(httptrace.WithClientTrace(dial, &httptrace.ClientTrace{
			GotConn: func(httptrace.GotConnInfo) { connected.Stop() },
		}))
	}
	resp, err := p.http.Do(req)
	if connected != nil {
		connected.Stop() // custom transports may return headers without emitting trace hooks
	}
	if err != nil {
		if cause := context.Cause(req.Context()); cause != nil {
			return cause
		}
		return fault.Transport(err)
	}
	defer resp.Body.Close()
	if telemetry.Enabled() {
		trace.SpanFromContext(ctx).SetAttributes(semconv.HTTPResponseStatusCode(resp.StatusCode))
	}
	if resp.StatusCode/100 != 2 {
		return statusError(resp)
	}
	return read(ctx, resp.Body)
}
