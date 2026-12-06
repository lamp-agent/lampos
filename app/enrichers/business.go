package enrichers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// BusinessQuery carries the owner established by the authenticated gateway.
// A model controls only Type and Ref; neither value selects an HTTP endpoint.
type BusinessQuery struct {
	AgentID   string `json:"agent_id,omitempty"`
	AppID     string `json:"app_id,omitempty"`
	ActorID   string `json:"actor_id,omitempty"`
	ActorType string `json:"actor_type,omitempty"`
	TenantID  string `json:"tenant_id"`
	UserID    string `json:"user_id"`
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Type      string `json:"type"`
	Ref       string `json:"ref"`
}
type Field struct {
	Label string `json:"label"`
	Value string `json:"value"`
}
type BusinessCard struct {
	Title       string  `json:"title"`
	Description string  `json:"description"`
	Fields      []Field `json:"fields"`
}
type BusinessRPC interface {
	Lookup(context.Context, BusinessQuery) (BusinessCard, error)
}
type BusinessRPCEnricher struct{ RPC BusinessRPC }

func (e BusinessRPCEnricher) Enrich(ctx context.Context, t stream.ParsedTag, s SessionContext) (*UICardPayload, error) {
	if e.RPC == nil || !safeID.MatchString(t.Type) || !safeID.MatchString(t.Ref) {
		return nil, errors.New("invalid business card reference")
	}
	c, err := e.RPC.Lookup(ctx, BusinessQuery{TenantID: s.TenantID, UserID: s.UserID, SessionID: s.SessionID, RunID: s.RunID, AgentID: s.AgentID,
		AppID: s.AppID, ActorID: s.ActorID, ActorType: s.ActorType, Type: t.Type, Ref: t.Ref})
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(c.Title) == "" || len(c.Title) > 1024 || len(c.Description) > 8192 || len(c.Fields) > 64 {
		return nil, errors.New("invalid business card")
	}
	out := make([]Field, len(c.Fields))
	for i, f := range c.Fields {
		if len(f.Label) > 256 || len(f.Value) > 2048 {
			return nil, errors.New("invalid business field")
		}
		out[i] = Field{safeText(f.Label), safeText(f.Value)}
	}
	return &UICardPayload{"business", map[string]any{"title": safeText(c.Title), "description": safeText(c.Description), "fields": out}}, nil
}

// HTTPBusinessRPC connects to the configured entity-detail or link-preview
// service. Deployments can authenticate this client with a transport (mTLS or
// service credentials); user access tokens are never forwarded to the service.
type HTTPBusinessRPC struct {
	endpoint string
	client   *http.Client
}

func NewHTTPBusinessRPC(endpoint string, client *http.Client) (*HTTPBusinessRPC, error) {
	u, e := fixedURL(endpoint)
	if e != nil {
		return nil, e
	}
	return &HTTPBusinessRPC{u.String(), noRedirect(client)}, nil
}
func (h *HTTPBusinessRPC) Lookup(ctx context.Context, q BusinessQuery) (BusinessCard, error) {
	var c BusinessCard
	b, err := json.Marshal(q)
	if err != nil {
		return c, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.endpoint, bytes.NewReader(b))
	if err != nil {
		return c, err
	}
	req.Header.Set("Content-Type", "application/json")
	telemetry.InjectTrace(ctx, req.Header)
	err = readJSON(h.client, req, &c)
	return c, err
}
