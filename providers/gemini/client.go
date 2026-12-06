// Package gemini adapts Gemini's GenerateContent and EmbedContent APIs.
package gemini

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	semconv "go.opentelemetry.io/otel/semconv/v1.38.0"
	"go.opentelemetry.io/otel/trace"
)

var modelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,255}$`)

type Client struct {
	endpoint model.Endpoint
	base     *url.URL
	http     *http.Client
	slots    chan struct{}
	key      func(string) string
}

func New(e model.Endpoint, client *http.Client, lookup func(string) string) (*Client, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	switch e.Protocol {
	case "gemini", "google-gemini", "gemini-embeddings":
	default:
		return nil, errors.New("expected a Gemini endpoint")
	}
	if !validModel(e.Model) {
		return nil, errors.New("invalid Gemini model name")
	}
	base, err := baseURL(e.BaseURL)
	if err != nil {
		return nil, err
	}
	if lookup == nil {
		lookup = os.Getenv
	}
	e.Pricing = e.Pricing.Clone()
	return &Client{endpoint: e, base: base, http: model.EndpointClient(client), slots: make(chan struct{}, e.MaxConcurrency), key: lookup}, nil
}

func baseURL(base string) (*url.URL, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("invalid Gemini base URL")
	}
	path := strings.TrimRight(u.Path, "/")
	if strings.HasSuffix(path, "/publishers/google") {
		return u, nil
	}
	return model.VersionedURL(base, "v1beta")
}

func validModel(id string) bool { return modelPattern.MatchString(strings.TrimPrefix(id, "models/")) }

func (p *Client) request(ctx context.Context, id, method string, stream bool, data []byte, read func(context.Context, io.Reader) error) error {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.endpoint.Timeout)
	defer cancel()
	if err := model.AcquireSlot(ctx, p.slots); err != nil {
		return err
	}
	defer func() { <-p.slots }()

	u := p.base.JoinPath("models", strings.TrimPrefix(id, "models/")+":"+method)
	if stream {
		u.RawQuery = "alt=sse"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	if env := p.endpoint.APIKeyEnv; env != "" {
		key := p.key(env)
		if key == "" {
			return errors.New("missing configured Gemini credential")
		}
		req.Header.Set("x-goog-api-key", key)
	}

	var connected *time.Timer
	if p.endpoint.ConnectTimeout > 0 {
		dial, stop := context.WithCancelCause(req.Context())
		defer stop(nil)
		connected = time.AfterFunc(p.endpoint.ConnectTimeout, func() { stop(context.DeadlineExceeded) })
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
	if telemetry.Enabled() {
		trace.SpanFromContext(ctx).SetAttributes(semconv.HTTPResponseStatusCode(resp.StatusCode))
	}
	if resp.StatusCode/100 != 2 {
		return fault.UpstreamHTTP(resp.StatusCode, api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), nil)
	}
	return read(ctx, resp.Body)
}

// A success body that has already started may include generated output or a
// usage receipt. Only a transport failure before its first byte permits replay.
func decodeReply(r io.Reader, destination any) error {
	buf := bufio.NewReader(io.LimitReader(r, 32<<20))
	if _, err := buf.Peek(1); err != nil {
		return fault.Transport(api.TransportError{Cause: err})
	}
	if err := json.NewDecoder(buf).Decode(destination); err != nil {
		return fault.New(fault.InternalInvariant, errors.New("invalid Gemini response"))
	}
	return nil
}

type wireError struct {
	Code    int    `json:"code"`
	Status  string `json:"status"`
	Details []struct {
		Type       string `json:"@type"`
		RetryDelay string `json:"retryDelay"`
	} `json:"details"`
}

func (e *wireError) fault() error {
	status := e.Code
	if status < 400 {
		switch e.Status {
		case "RESOURCE_EXHAUSTED":
			status = http.StatusTooManyRequests
		case "INTERNAL", "UNAVAILABLE", "DEADLINE_EXCEEDED":
			status = http.StatusServiceUnavailable
		}
	}
	var delay time.Duration
	for _, detail := range e.Details {
		if detail.Type == "type.googleapis.com/google.rpc.RetryInfo" {
			if d, err := time.ParseDuration(detail.RetryDelay); err == nil {
				delay = max(delay, d)
			}
		}
	}
	return fault.UpstreamHTTP(status, delay, nil)
}
