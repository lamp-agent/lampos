package gateway

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
)

func interopLimit(a, b int64) int64 {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

// checkInteropQuota runs after authentication and Agent policy resolution.
// The task adapter binds a protocol task to its run before supplying runID.
// This probe spends nothing. The runtime still reserves each model/tool call.
func (s *service) checkInteropQuota(ctx context.Context, c interop.Caller, snap registry.Snapshot, runID string) error {
	app, business := strings.CutPrefix(c.Owner.TenantID, "app.")
	if c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) || snap.Version.AgentID != c.AgentID || snap.Definition.ID != c.AgentID ||
		business && (app != c.AppID || !validAppID(c.AppID)) || !business && c.AppID != "" {
		return api.ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	scope := quota.Scope{Tenant: c.Owner.TenantID, App: c.AppID, User: c.Owner.UserID, Agent: c.AgentID, Run: runID}
	l := s.config.Quota
	d := snap.Version.HarnessDefaults
	l.AgentDailyTokens = interopLimit(l.AgentDailyTokens, d.DailyTokenQuota)
	l.MaxRunTokens = interopLimit(l.MaxRunTokens, d.MaxRunTokens)
	l.MaxRunSteps = interopLimit(l.MaxRunSteps, d.MaxRunSteps)
	l.MaxRunToolCalls = interopLimit(l.MaxRunToolCalls, d.MaxRunToolCalls)
	if business {
		limit, err := s.appDailyTokenQuota(ctx, c.AppID)
		if err != nil {
			return err
		}
		l.AppDailyTokens = interopLimit(l.AppDailyTokens, limit)
		// Match quotaContext's human-vs-bot attribution exactly.
		if c.ActorType == "HUMAN" || c.ActorType == "" {
			if !api.ValidExternalID(c.ActorID) {
				return api.ErrForbidden
			}
			scope.User = c.ActorID
		}
	}
	if runID != "" {
		if s.runs == nil {
			return errWorkbenchUnavailable
		}
		r, err := s.runs.GetRun(ctx, c.Owner, runID)
		if err != nil {
			return err
		}
		if r.Owner != c.Owner || r.ID != runID {
			return api.ErrForbidden
		}
		scope.CreatedAt = r.CreatedAt
		var o engine.RunOverrides
		if len(r.Overrides) > 0 && json.Unmarshal(r.Overrides, &o) != nil {
			return api.ErrInvalid
		}
		if o.MaxRunTokens != nil {
			l.MaxRunTokens = interopLimit(l.MaxRunTokens, *o.MaxRunTokens)
		}
		if o.MaxRunSteps != nil {
			l.MaxRunSteps = interopLimit(l.MaxRunSteps, *o.MaxRunSteps)
		}
		if o.MaxRunToolCalls != nil {
			l.MaxRunToolCalls = interopLimit(l.MaxRunToolCalls, *o.MaxRunToolCalls)
		}
	}
	if err := l.Validate(); err != nil {
		return err
	}
	if !l.TokenLimited() && (runID == "" || l.MaxRunSteps == 0 && l.MaxRunToolCalls == 0) {
		return nil
	}
	if s.interopLedger == nil {
		return errWorkbenchUnavailable
	}
	return s.interopLedger.Check(ctx, scope, l)
}
