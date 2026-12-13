// Package client implements the authenticated trigger-control RPC contract.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

const Path = "/internal/lamp/scheduler/v1/"
const MaxEventBytes = 64 << 10
const MaxRPCBytes = 128 << 10

var ErrUnavailable = fmt.Errorf("scheduler: %w", api.ErrUnavailable)

var errInvalidResponse = errors.New("invalid scheduler response")

type capacityError struct {
	cause error
	after time.Duration
}

func (e capacityError) Error() string             { return e.cause.Error() }
func (e capacityError) Unwrap() error             { return e.cause }
func (e capacityError) RetryDelay() time.Duration { return e.after }

type Request struct {
	Caller    pulse.Caller           `json:"caller"`
	ID        string                 `json:"id,omitempty"`
	Revision  int64                  `json:"revision,omitempty"`
	Spec      pulse.Spec             `json:"spec,omitzero"`
	Filter    pulse.Filter           `json:"filter,omitzero"`
	Body      []byte                 `json:"body,omitempty"`
	Signature string                 `json:"signature,omitempty"`
	Lookup    pulse.EventStatusQuery `json:"lookup,omitzero"`
}

type Client struct {
	origin string
	mint   func() (string, error)
	http   *http.Client
}

func New(origin string, mint func() (string, error), transport http.RoundTripper) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.Scheme != "https" && u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || u.EscapedPath() != "" && u.EscapedPath() != "/" || mint == nil {
		return nil, errors.New("invalid scheduler RPC origin or signer")
	}
	return &Client{strings.TrimSuffix(origin, "/"), mint, &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) call(ctx context.Context, method string, in Request, out any) error {
	raw, err := json.Marshal(in)
	if err != nil || len(raw) > MaxRPCBytes {
		return api.ErrInvalid
	}
	token, err := c.mint()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.origin+Path+method, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return api.TransportError{Cause: err}
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNoContent:
		if out == nil {
			return nil
		}
		return errInvalidResponse
	case http.StatusOK:
		if out == nil {
			return errInvalidResponse
		}
		// The control plane caps list pages at 200 items, with bounded instructions.
		if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
			return errInvalidResponse
		}
		return nil
	case 400, 413:
		return api.ErrInvalid
	case 403:
		return api.ErrForbidden
	case 404:
		return pulse.ErrNotFound
	case 409:
		var envelope struct {
			Code string `json:"code"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&envelope) == nil && envelope.Code == "trigger_pending_events" {
			return pulse.ErrPendingEvents
		}
		return api.ErrConflict
	case 412:
		return pulse.ErrRevisionConflict
	case 429:
		var envelope struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&envelope)
		cause := api.ErrQuotaExceeded
		if envelope.Code == "trigger_buffer_full" {
			cause = pulse.ErrBufferFull
		}
		return capacityError{cause, api.ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())}
	case 408, 502, 503, 504:
		return ErrUnavailable
	default:
		return errInvalidResponse
	}
}
func (c *Client) Create(ctx context.Context, p pulse.Caller, s pulse.Spec) (t pulse.Trigger, err error) {
	err = c.call(ctx, "Create", Request{Caller: p, Spec: s}, &t)
	return
}
func (c *Client) Get(ctx context.Context, p pulse.Caller, id string) (t pulse.Trigger, err error) {
	err = c.call(ctx, "Get", Request{Caller: p, ID: id}, &t)
	return
}
func (c *Client) List(ctx context.Context, p pulse.Caller, f pulse.Filter) (t []pulse.Trigger, err error) {
	err = c.call(ctx, "List", Request{Caller: p, Filter: f}, &t)
	return
}
func (c *Client) Update(ctx context.Context, p pulse.Caller, id string, revision int64, s pulse.Spec) (t pulse.Trigger, err error) {
	err = c.call(ctx, "Update", Request{Caller: p, ID: id, Revision: revision, Spec: s}, &t)
	return
}
func (c *Client) Cancel(ctx context.Context, p pulse.Caller, id string, revision int64) error {
	return c.call(ctx, "Cancel", Request{Caller: p, ID: id, Revision: revision}, nil)
}
func (c *Client) Ingest(ctx context.Context, p pulse.Caller, id string, body []byte, signature string) (r pulse.Receipt, err error) {
	err = c.call(ctx, "Ingest", Request{Caller: p, ID: id, Body: body, Signature: signature}, &r)
	return
}
func (c *Client) EventStatus(ctx context.Context, p pulse.Caller, id string, q pulse.EventStatusQuery) (r pulse.EventStatus, err error) {
	err = c.call(ctx, "EventStatus", Request{Caller: p, ID: id, Lookup: q}, &r)
	if err == nil && !r.ValidFor(q) {
		return pulse.EventStatus{}, ErrUnavailable
	}
	return
}

var _ pulse.Control = (*Client)(nil)
var _ pulse.EventStatusReader = (*Client)(nil)
