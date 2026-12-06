// Package hands defines the authenticated, network-only runtime to computer API.
package hands

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
)

const (
	WorkerLane    = "worker"
	PersonalLane  = "personal_computer"
	MaxReplyBytes = 4 << 20
)

type RunRequest struct {
	RunID           string            `json:"run_id,omitempty"`
	OperationID     string            `json:"operation_id,omitempty"`
	BrowserWorkflow bool              `json:"browser_workflow,omitempty"`
	TargetDomains   []string          `json:"target_domains,omitempty"`
	AgentID         string            `json:"agent_id,omitempty"`
	AgentVersion    int               `json:"agent_version,omitempty"`
	BundleDigest    string            `json:"bundle_digest"`
	Skill           string            `json:"skill_name"`
	Path            string            `json:"script_rel_path"`
	Lane            string            `json:"sandbox_lane"`
	Args            []string          `json:"args,omitempty"`
	Stdin           json.RawMessage   `json:"stdin,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	SessionID       string            `json:"session_id,omitempty"`
	SessionKind     string            `json:"session_kind,omitempty"`
	SessionTitle    string            `json:"session_title,omitempty"`
	TimeoutMS       int               `json:"timeout_ms,omitempty"`
}

type Result struct {
	// Workflow is populated by the guest's trusted replay executor, never from script output.
	Workflow  *browserflow.Receipt `json:"workflow,omitempty"`
	Stdout    string               `json:"stdout"`
	Stderr    string               `json:"stderr"`
	ExitCode  int                  `json:"exit_code"`
	Truncated bool                 `json:"truncated"`
}

type DesktopRequest struct {
	RunID           string                  `json:"run_id,omitempty"`
	OperationID     string                  `json:"operation_id,omitempty"`
	AgentID         string                  `json:"agent_id,omitempty"`
	AgentVersion    int                     `json:"agent_version,omitempty"`
	Action          string                  `json:"action"`
	DesktopSnapshot *DesktopSnapshotOptions `json:"desktop_snapshot,omitempty"`
	DesktopAction   *DesktopActionRequest   `json:"desktop_action,omitempty"`
	Command         string                  `json:"command,omitempty"`
	Args            []string                `json:"args,omitempty"`
	URL             string                  `json:"url,omitempty"`
	Method          string                  `json:"method,omitempty"`
	Params          json.RawMessage         `json:"params,omitempty"`
	Selector        string                  `json:"selector,omitempty"`
	Ref             string                  `json:"ref,omitempty"`
	X               *float64                `json:"x,omitempty"`
	Y               *float64                `json:"y,omitempty"`
	DeltaX          float64                 `json:"delta_x,omitempty"`
	DeltaY          float64                 `json:"delta_y,omitempty"`
	AnnotateSoM     bool                    `json:"annotate_som,omitempty"`
	Text            string                  `json:"text,omitempty"`
	LeaseID         string                  `json:"lease_id,omitempty"`
	TimeoutMS       int                     `json:"timeout_ms,omitempty"`
	SessionID       string                  `json:"session_id,omitempty"`
	SessionKind     string                  `json:"session_kind,omitempty"`
	SessionTitle    string                  `json:"session_title,omitempty"`
}

type DesktopResult struct {
	Trace            *browserflow.BrowserActionTrace `json:"trace,omitempty"`
	ActiveLeaseCount int                             `json:"active_lease_count,omitempty"`
	State            string                          `json:"state"`
	SandboxID        string                          `json:"sandbox_id"`
	HostID           string                          `json:"host_id"`
	Result           *Result                         `json:"result,omitempty"`
	Data             json.RawMessage                 `json:"data,omitempty"`
	LeaseID          string                          `json:"lease_id,omitempty"`
	ExpiresAt        time.Time                       `json:"expires_at,omitzero"`
}

type Client struct {
	base  *url.URL
	token string
	sign  HeaderSigner
	http  *http.Client
}

type HeaderSigner func(context.Context, api.Scope, string, http.Header) error

func NewClient(baseURL, token string, transport *http.Client) (*Client, error) {
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return nil, errors.New("invalid Hands service credential")
	}
	return newClient(baseURL, token, nil, transport)
}

func NewSignedClient(baseURL string, sign HeaderSigner, transport *http.Client) (*Client, error) {
	if sign == nil {
		return nil, api.ErrInvalid
	}
	return newClient(baseURL, "", sign, transport)
}

func newClient(baseURL, token string, sign HeaderSigner, transport *http.Client) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("invalid Hands service configuration")
	}
	c := http.Client{Timeout: 90 * time.Second}
	if transport != nil {
		c = *transport
	}
	if c.Timeout <= 0 {
		c.Timeout = 90 * time.Second
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{base: u, token: token, sign: sign, http: &c}, nil
}

func (c *Client) header(ctx context.Context, owner api.Scope, session string) (http.Header, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	h := make(http.Header)
	h.Set("X-Lamp-Tenant", base64.RawURLEncoding.EncodeToString([]byte(owner.TenantID)))
	h.Set("X-Lamp-User", base64.RawURLEncoding.EncodeToString([]byte(owner.UserID)))
	if c.sign != nil {
		if err := c.sign(ctx, owner, session, h); err != nil {
			return nil, err
		}
	} else {
		h.Set("Authorization", "Bearer "+c.token)
		if session != "" {
			h.Set(SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(session)))
		}
	}
	return h, nil
}

func (c *Client) StreamEndpointForSessionContext(ctx context.Context, owner api.Scope, sessionID, leaseID string) (string, http.Header, error) {
	if !ValidSessionID(sessionID) || len(leaseID) == 0 || len(leaseID) > 128 || strings.ContainsAny(leaseID, "/?#\\%") || leaseID == "." || leaseID == ".." {
		return "", nil, api.ErrInvalid
	}
	h, err := c.header(ctx, owner, sessionID)
	if err != nil {
		return "", nil, err
	}
	u := c.base.JoinPath("v1/hands/desktop/stream", leaseID)
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else {
		u.Scheme = "ws"
	}
	return u.String(), h, nil
}

func (c *Client) Run(ctx context.Context, owner api.Scope, request RunRequest) (Result, error) {
	var result Result
	err := c.callScoped(ctx, owner, request.SessionID, "v1/hands/run", request, &result)
	return result, err
}

func (c *Client) Desktop(ctx context.Context, owner api.Scope, request DesktopRequest) (DesktopResult, error) {
	var result DesktopResult
	err := c.callScoped(ctx, owner, request.SessionID, "v1/hands/desktop", request, &result)
	return result, err
}

type StatusError struct {
	Code       int
	RetryAfter time.Duration
}

func (e StatusError) UpstreamStatus() int { return e.Code }

func (e StatusError) RetryDelay() time.Duration { return e.RetryAfter }

func (e StatusError) Error() string {
	return fmt.Sprintf("Hands returned HTTP %d", e.Code)
}

// Temporary identifies responses for which the same job request can be polled again.
func (e StatusError) Temporary() bool {
	cause := e.Unwrap()
	return cause == api.ErrUnavailable || cause == context.DeadlineExceeded
}

func (e StatusError) Unwrap() error {
	switch e.Code {
	case http.StatusBadRequest:
		return api.ErrInvalid
	case http.StatusForbidden, http.StatusUnauthorized:
		return api.ErrForbidden
	case http.StatusConflict:
		return api.ErrConflict
	case http.StatusTooManyRequests:
		return api.ErrQuotaExceeded
	case http.StatusGatewayTimeout:
		return context.DeadlineExceeded
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusBadGateway, http.StatusServiceUnavailable:
		return api.ErrUnavailable
	}
	return nil
}

func (c *Client) call(ctx context.Context, owner api.Scope, path string, input, output any) error {
	return c.callScoped(ctx, owner, "", path, input, output)
}

func (c *Client) callScoped(ctx context.Context, owner api.Scope, session, path string, input, output any) error {
	h, err := c.header(ctx, owner, session)
	if err != nil {
		return err
	}
	body, err := json.Marshal(input)
	if err != nil {
		return api.ErrInvalid
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base.JoinPath(path).String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header = h
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return api.TransportError{Cause: err}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return StatusError{Code: res.StatusCode, RetryAfter: api.ParseRetryAfter(res.Header.Get("Retry-After"), time.Now())}
	}
	limit := MaxReplyBytes
	if _, snapshot := output.(*SnapshotResult); snapshot {
		limit = MaxSnapshotReply
	}
	if q, ok := input.(DesktopRequest); ok && q.Action == DesktopSnapshotAction {
		limit = MaxDesktopSnapshotBytes + (64 << 10)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, int64(limit)+1))
	if err != nil || len(data) > limit || json.Unmarshal(data, output) != nil {
		return errors.New("invalid Hands response")
	}
	return nil
}
