package hands

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// PluginQuery binds the deployment inventory to an authenticated status read.
type PluginQuery struct {
	SessionID    string `json:"session_id"`
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
}

func (c *Client) PluginDescriptors(ctx context.Context, owner api.Scope, session, agent string, version int) (json.RawMessage, error) {
	if !ValidSessionID(session) || !api.ValidAgentID(agent) || version < 1 {
		return nil, api.ErrInvalid
	}
	var out json.RawMessage
	err := c.callScoped(ctx, owner, session, "v1/hands/plugins", PluginQuery{session, agent, version}, &out)
	return out, err
}
