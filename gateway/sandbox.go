package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/skills"
)

const maxSandboxResponse = 64 << 10

type sandboxClient struct {
	url   string
	token string
	http  *http.Client
}

// configuredSandbox binds a deployment-owned execution controller. Skill selectors
// and script parameters can never override its address or supply authentication.
func configuredSandbox() (skills.SandboxExecutor, error) {
	endpoint := os.Getenv("LAMP_SANDBOX_URL")
	if endpoint == "" {
		return nil, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid sandbox controller URL")
	}
	token := os.Getenv("LAMP_SANDBOX_TOKEN")
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return nil, errors.New("sandbox controller requires a valid bearer credential")
	}
	return &sandboxClient{
		url:   u.String(),
		token: token,
		http: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (s *sandboxClient) RunSkillScript(ctx context.Context, owner api.Scope, script skills.ScriptRequest) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	run, err := declaredRunRequest(ctx, owner, "", script)
	if err != nil {
		return nil, err
	}

	type ownerWire struct {
		TenantID string `json:"tenant_id"`
		UserID   string `json:"user_id"`
	}
	wire := struct {
		Owner ownerWire `json:"owner"`
		skills.ScriptRequest
		SessionID    string `json:"session_id,omitempty"`
		SessionKind  string `json:"session_kind,omitempty"`
		SessionTitle string `json:"session_title,omitempty"`
		AgentID      string `json:"agent_id,omitempty"`
		AgentVersion int    `json:"agent_version,omitempty"`
	}{
		AgentID: run.AgentID, AgentVersion: run.AgentVersion, Owner: ownerWire{TenantID: owner.TenantID, UserID: owner.UserID},
		ScriptRequest: script,
		SessionID:     run.SessionID, SessionKind: run.SessionKind, SessionTitle: run.SessionTitle,
	}
	if wire.Args == nil {
		wire.Args = []string{}
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid script arguments", api.ErrInvalid)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid sandbox controller request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, errors.New("sandbox controller unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("sandbox controller HTTP %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSandboxResponse+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("unable to read sandbox response")
	}
	var response struct {
		Result json.RawMessage `json:"result"`
	}
	if len(raw) > maxSandboxResponse || json.Unmarshal(raw, &response) != nil || len(response.Result) == 0 {
		return nil, errors.New("invalid sandbox controller response")
	}
	// Only release result. Scan decoded JSON strings (including property names) so
	// escaped source text or a credential echoed by the controller cannot leak.
	d := json.NewDecoder(bytes.NewReader(response.Result))
	d.UseNumber()
	for {
		token, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.New("invalid sandbox result")
		}
		if text, ok := token.(string); ok && (strings.Contains(text, s.token) || script.Source != "" && strings.Contains(text, script.Source)) {
			return nil, errors.New("sandbox controller returned protected data")
		}
	}
	return response.Result, nil
}
