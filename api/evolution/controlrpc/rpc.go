// Package controlrpc connects the authenticated gateway to the offline evolution service.
package controlrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
)

const Path = "/internal/lamp/evolved/v1/control"
const MaxResponse = 16 << 20

var ErrUnavailable = errors.New("evolution service unavailable")

type request struct {
	History *evolution.HistoryQuery    `json:"history,omitempty"`
	Action  string                     `json:"action"`
	Owner   api.Scope                  `json:"owner"`
	Agent   string                     `json:"agent_id"`
	ID      string                     `json:"id,omitempty"`
	Policy  *evolution.Policy          `json:"policy,omitempty"`
	Suite   *evolution.AgentSuiteInput `json:"suite,omitempty"`
	Version int                        `json:"suite_version,omitempty"`
	Digest  string                     `json:"suite_sha256,omitempty"`
}

// NewHandler accepts a verifier for the gateway workload, scoped to the evolved audience.
// Control authorizes the specified owner and Agent again in its storage transaction.
func NewHandler(control evolution.Control, verify func(string) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+Path, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if len(r.Header.Values("Authorization")) != 1 || !ok || token == "" || verify == nil || verify(token) != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if control == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var in request
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&in) != nil || dec.Decode(new(json.RawMessage)) != io.EOF || !api.ValidExternalID(in.Owner.TenantID) || !api.ValidExternalID(in.Owner.UserID) || !api.ValidAgentID(in.Agent) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		value, err := dispatch(r.Context(), control, in)
		if err != nil {
			w.WriteHeader(statusFor(err))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(value); errors.Is(err, api.ErrInvalid) {
			// A rejected response is a service failure, not a bad client input.
			// The encoder validates the entire value before writing its body.
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return mux
}

func dispatch(ctx context.Context, c evolution.Control, in request) (any, error) {
	if (in.Action == "history") != (in.History != nil) ||
		(in.Action == "set-policy") != (in.Policy != nil) ||
		(in.Action == "publish-suite") != (in.Suite != nil) ||
		(in.Action != "get-suite" && in.Action != "trigger-suite" && in.Version != 0) ||
		(in.Action != "trigger-suite" && in.Digest != "") {
		return nil, api.ErrInvalid
	}
	switch in.Action {
	case "history":
		if in.ID != "" || !in.History.Valid() || api.IsSystemAgentID(in.Agent) {
			return nil, api.ErrInvalid
		}
		return readHistory(ctx, c, in.Owner, in.Agent, *in.History)
	case "publish-suite", "get-suite", "list-suites", "trigger-suite":
		return dispatchSuite(ctx, c, in)
	case "list", "list-browser-workflows", "get-policy", "set-policy":
		if in.ID != "" {
			return nil, api.ErrInvalid
		}
		if in.Action == "list" {
			return c.List(ctx, in.Owner, in.Agent)
		}
		if in.Action == "list-browser-workflows" {
			reader, ok := c.(evolution.BrowserWorkflowReader)
			if !ok {
				return nil, ErrUnavailable
			}
			return reader.ListBrowserWorkflows(ctx, in.Owner, in.Agent)
		}
		p, ok := c.(evolution.PolicyControl)
		if !ok {
			return nil, ErrUnavailable
		}
		if in.Action == "get-policy" {
			return p.GetPolicy(ctx, in.Owner, in.Agent)
		}
		policy, err := in.Policy.Normalized()
		if err != nil {
			return nil, err
		}
		return p.ConfigurePolicy(ctx, in.Owner, in.Agent, policy)
	case "trigger", "approve", "reject", "rollback", "start-trial":
		if !ValidUUID(in.ID) {
			return nil, api.ErrInvalid
		}
		if in.Action == "trigger" {
			return c.Trigger(ctx, in.Owner, in.Agent, in.ID)
		}
		return c.Decide(ctx, in.Owner, in.Agent, in.ID, in.Action)
	default:
		return nil, api.ErrInvalid
	}
}

func ValidUUID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, b := range []byte(id) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if b != '-' {
				return false
			}
			continue
		}
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, api.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, api.ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, evolution.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, api.ErrConflict):
		return http.StatusConflict
	default:
		return http.StatusServiceUnavailable
	}
}

type Client struct {
	origin string
	mint   func() (string, error)
	http   *http.Client
}

func NewClient(origin string, mint func() (string, error), transport http.RoundTripper) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.Scheme != "http" && u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.EscapedPath() != "" && u.EscapedPath() != "/" || mint == nil {
		return nil, errors.New("invalid evolution control origin or signer")
	}
	return &Client{origin: strings.TrimSuffix(origin, "/"), mint: mint, http: &http.Client{Transport: transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) call(ctx context.Context, in request, out any) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	token, err := c.mint()
	if err != nil {
		return err
	}
	r, err := http.NewRequestWithContext(ctx, "POST", c.origin+Path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnavailable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 400, 413:
		return api.ErrInvalid
	case 403:
		return api.ErrForbidden
	case 404:
		return evolution.ErrNotFound
	case 409:
		return api.ErrConflict
	case 200:
		b, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponse+1))
		if err != nil || len(b) > MaxResponse || json.Unmarshal(b, out) != nil {
			return ErrUnavailable
		}
		return nil
	default:
		return ErrUnavailable
	}
}

func (c *Client) List(ctx context.Context, o api.Scope, a string) (rows []evolution.Campaign, err error) {
	err = c.call(ctx, request{Action: "list", Owner: o, Agent: a}, &rows)
	if err != nil {
		// A malformed aggregate on a later row invalidates the entire page.
		return nil, err
	}
	return
}
func (c *Client) ListBrowserWorkflows(ctx context.Context, o api.Scope, a string) (rows []evolution.BrowserWorkflowStats, err error) {
	err = c.call(ctx, request{Action: "list-browser-workflows", Owner: o, Agent: a}, &rows)
	return
}
func (c *Client) Trigger(ctx context.Context, o api.Scope, a, id string) (row evolution.Campaign, err error) {
	err = c.call(ctx, request{Action: "trigger", Owner: o, Agent: a, ID: id}, &row)
	return
}
func (c *Client) Decide(ctx context.Context, o api.Scope, a, id, action string) (row evolution.Campaign, err error) {
	if action != "approve" && action != "reject" && action != "rollback" && action != "start-trial" {
		return row, api.ErrInvalid
	}
	err = c.call(ctx, request{Action: action, Owner: o, Agent: a, ID: id}, &row)
	return
}
func (c *Client) GetPolicy(ctx context.Context, o api.Scope, a string) (p evolution.Policy, err error) {
	err = c.call(ctx, request{Action: "get-policy", Owner: o, Agent: a}, &p)
	return
}
func (c *Client) ConfigurePolicy(ctx context.Context, o api.Scope, a string, p evolution.Policy) (out evolution.Policy, err error) {
	err = c.call(ctx, request{Action: "set-policy", Owner: o, Agent: a, Policy: &p}, &out)
	return
}
