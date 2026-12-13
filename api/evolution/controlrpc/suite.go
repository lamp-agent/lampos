package controlrpc

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
)

// SuiteTrigger checks the reference inside the same transaction as campaign
// admission. A read followed by an unguarded trigger would race a publication.
type SuiteTrigger interface {
	TriggerForSuite(context.Context, api.Scope, string, string, int, string) (evolution.Campaign, error)
}

func ValidSuiteReference(version int, digest string) bool {
	if version < 1 || version > 1<<31-1 || len(digest) != 64 || strings.ToLower(digest) != digest {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

func dispatchSuite(ctx context.Context, c evolution.Control, in request) (any, error) {
	if api.IsSystemAgentID(in.Agent) {
		return nil, api.ErrForbidden
	}
	if in.Action == "trigger-suite" {
		if !ValidUUID(in.ID) || !ValidSuiteReference(in.Version, in.Digest) {
			return nil, api.ErrInvalid
		}
		t, ok := c.(SuiteTrigger)
		if !ok {
			return nil, ErrUnavailable
		}
		return t.TriggerForSuite(ctx, in.Owner, in.Agent, in.ID, in.Version, in.Digest)
	}
	if in.ID != "" {
		return nil, api.ErrInvalid
	}
	s, ok := c.(evolution.AgentSuiteControl)
	if !ok {
		return nil, ErrUnavailable
	}
	switch in.Action {
	case "list-suites":
		return s.ListAgentSuites(ctx, in.Owner, in.Agent)
	case "get-suite":
		if in.Version < 0 || in.Version > 1<<31-1 {
			return nil, api.ErrInvalid
		}
		return s.GetAgentSuite(ctx, in.Owner, in.Agent, in.Version)
	case "publish-suite":
		if _, err := in.Suite.Normalized(); err != nil {
			return nil, api.ErrInvalid
		}
		return s.PublishAgentSuite(ctx, in.Owner, in.Agent, *in.Suite)
	default:
		return nil, api.ErrInvalid
	}
}

func (c *Client) PublishAgentSuite(ctx context.Context, o api.Scope, agent string, in evolution.AgentSuiteInput) (ref evolution.AgentSuiteRef, err error) {
	err = c.call(ctx, request{Action: "publish-suite", Owner: o, Agent: agent, Suite: &in}, &ref)
	return
}
func (c *Client) GetAgentSuite(ctx context.Context, o api.Scope, agent string, version int) (suite evolution.AgentSuite, err error) {
	err = c.call(ctx, request{Action: "get-suite", Owner: o, Agent: agent, Version: version}, &suite)
	if err == nil && (suite.Validate() != nil || version != 0 && suite.Version != version) {
		return evolution.AgentSuite{}, ErrUnavailable
	}
	return
}
func (c *Client) ListAgentSuites(ctx context.Context, o api.Scope, agent string) (rows []evolution.AgentSuiteRef, err error) {
	err = c.call(ctx, request{Action: "list-suites", Owner: o, Agent: agent}, &rows)
	return
}
func (c *Client) TriggerForSuite(ctx context.Context, o api.Scope, agent, op string, version int, digest string) (campaign evolution.Campaign, err error) {
	err = c.call(ctx, request{Action: "trigger-suite", Owner: o, Agent: agent, ID: op, Version: version, Digest: digest}, &campaign)
	return
}
