package engine

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/providers"
)

// Derive from the stored session on every entry, including after a lease handoff.
// A caller's context can corroborate the owner; it cannot downgrade provenance.
func toolCompartment(ctx context.Context, s harness.Session) (traffic.Compartment, error) {
	c, err := traffic.ForRequest(ctx, s.Owner.TenantID, s.Owner.UserID)
	if err != nil {
		return c, err
	}
	if c.Class == traffic.DrillShadow && s.AppID != "" && s.AppID != c.AppID {
		return c, traffic.ErrChaosOnRealUserForbidden
	}
	return c, nil
}

// The script is a local, bounded interpreter with no ambient capabilities.
// Each nested tool crosses this gate using its own operation and lease.
func shadowTool(ctx context.Context, s harness.Session, name string) (bool, error) {
	c, err := toolCompartment(ctx, s)
	return c.Class == traffic.DrillShadow && name != "run_tool_script", err
}

func (h *DynamicHarness) shadowInvocation(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall, class api.SideEffectClass, key string, claim *store.Run) (json.RawMessage, error) {
	comp, err := toolCompartment(ctx, s)
	if err != nil || comp.Class != traffic.DrillShadow {
		return nil, traffic.ErrChaosOnRealUserForbidden
	}
	recorder := h.cfg.DrillRecorder
	if recorder == nil {
		return nil, api.ErrForbidden
	}
	r := traffic.ToolReceipt{Compartment: comp, SessionID: s.ID, OperationID: key, ToolName: c.Name, Arguments: json.RawMessage(c.Arguments)}
	if claim != nil {
		if err := h.cfg.Durable.CheckRunLease(ctx, *claim); err != nil {
			return nil, err
		}
		r.RunID = claim.ID
	}
	// Evaluate the mandatory IFC checks before even an explicitly registered twin.
	// Persist an attempted denied call without invoking a read or a live plugin.
	reason, policyErr := h.checkIFC(ctx, s, p, defs, c)
	if reason != "" && policyErr == nil {
		policyErr = api.ErrForbidden
	}
	if policyErr != nil {
		r.Result = json.RawMessage(`{"status":"POLICY_BLOCKED","synthetic":true}`)
	} else {
		if h.cfg.ShadowTools.UsesReadTwin(c.Name, class) {
			r.Result, err = recorder.LookupDrillTool(ctx, r, claim)
			if err != nil {
				return nil, err
			}
		}
		if r.Result == nil {
			if toolRoute(c.Name) == jobRoute && chaos.TakeFor(ctx, comp.TenantID, comp.UserID, chaos.SandboxWakeFail) {
				r.Result = json.RawMessage(`{"status":"SANDBOX_UNAVAILABLE","synthetic":true}`)
			} else {
				r.Result, err = h.cfg.ShadowTools.Result(ctx, comp, c.Name, class, r.Arguments)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	raw, err := recorder.RecordDrillTool(ctx, r, claim)
	if err != nil {
		return nil, err
	}
	if policyErr != nil {
		return nil, policyErr
	}
	if err = observeIFCOutput(ctx, c.Name, raw); err != nil {
		return nil, err
	}
	return h.inline(ctx, s, c.Name, raw)
}

func (h *DynamicHarness) shadowDefinitions() []providers.ToolDefinition {
	var defs []providers.ToolDefinition
	for _, n := range h.cfg.ShadowTools.Names() {
		t, _ := h.cfg.ShadowTools.Definition(n)
		defs = append(defs, providers.ToolDefinition{Name: n, Description: t.Description, Parameters: t.Parameters, UntrustedOutput: true})
	}
	return defs
}
