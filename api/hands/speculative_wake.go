package hands

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	SpeculativeWakeScope      = "computer:personal:speculative_wake"
	SpeculativeWakePath       = "/v1/hands/sandbox-lease/speculative-wake"
	DefaultSpeculativeHoldTTL = 90 * time.Second
	MinSpeculativeHoldTTL     = time.Millisecond
	MaxSpeculativeHoldTTL     = 5 * time.Minute
)

// SpeculativeWakeRequest has no command, draft, run identity or renew action.
// Runtime signs the exact hold so an intermediary cannot lengthen it.
type SpeculativeWakeRequest struct {
	SessionID    string `json:"session_id"`
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
	HoldMS       int64  `json:"hold_ms"`
}

func (q SpeculativeWakeRequest) Validate() error {
	if !ValidSessionID(q.SessionID) || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 ||
		q.HoldMS < MinSpeculativeHoldTTL.Milliseconds() || q.HoldMS > MaxSpeculativeHoldTTL.Milliseconds() {
		return api.ErrInvalid
	}
	return nil
}

type SpeculativeWakeResult struct {
	Accepted bool `json:"accepted"`
}

func (c *Client) WakeSpeculatively(ctx context.Context, owner api.Scope, q SpeculativeWakeRequest) (bool, error) {
	if err := q.Validate(); err != nil {
		return false, err
	}
	if c.sign == nil {
		return false, api.ErrForbidden
	}
	var result SpeculativeWakeResult
	err := c.callScoped(ctx, owner, q.SessionID, SpeculativeWakePath, q, &result)
	return result.Accepted && err == nil, err
}
