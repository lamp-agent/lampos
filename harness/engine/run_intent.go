package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
)

func uncertainDispatch(err error) bool {
	if errors.Is(err, api.ErrConflict) && !errors.Is(err, api.ErrToolNotDispatched) {
		return true
	}
	if f := toolFault(err); selfCorrectable(f) || f.Category() == fault.CapacityExhausted {
		return false
	}
	return !errors.Is(err, api.ErrToolNotDispatched) && !errors.Is(err, api.ErrInvalid) && !errors.Is(err, api.ErrForbidden)
}

const (
	phaseModelSaved  = "MODEL_TURN_SAVED"
	phaseDispatching = "TOOL_DISPATCHING"
	phaseCommitted   = "STEP_COMMITTED"

	directRoute = "direct"
	jobRoute    = "hands_job"
	codeRoute   = "journaled_code"
	shadowRoute = "shadow_sink"
)

type dispatchIntent = store.ToolDispatchIntent

func toolFingerprint(call providers.ToolCall) string {
	return store.ToolCallFingerprint(call.Name, call.Arguments)
}

func toolRoute(name string) string {
	switch name {
	case "run_tool_script":
		return codeRoute
	case "run_skill_script", "computer_exec", "computer_install", "computer_terminal",
		"computer_browser_navigate", "computer_browser_click", "computer_browser_type",
		"computer_browser_select", "computer_browser_press", "computer_browser_download",
		"computer_browser_hover", "computer_browser_scroll", "computer_desktop_action":
		return jobRoute
	default:
		return directRoute
	}
}

func (h *DynamicHarness) toolClass(ctx context.Context, owner api.Scope, p HarnessProfile, name string) (api.SideEffectClass, error) {
	if name == "generate_media" {
		return api.ExternalMutation, nil
	}
	switch name {
	case "canvas_create", "canvas_patch":
		return api.Idempotent, nil
	case "canvas_read", "edge_list_files", "edge_read_file":
		return api.ReadOnly, nil
	case "edge_write_file", "edge_delete_file", "edge_exec_command":
		return api.ExternalMutation, nil
	case "edge_expose_port":
		return api.Idempotent, nil
	case "schedule_wakeup", "cancel_wakeup":
		return api.Idempotent, nil
	case "list_wakeups":
		return api.ReadOnly, nil
	}
	if tool, ok := p.remoteTools[name]; ok {
		return tool.SideEffectClass, nil
	}
	if class, ok := h.cfg.ToolPacks.Effect(name); ok {
		return class, nil
	}
	switch toolRoute(name) {
	case jobRoute:
		return api.Idempotent, nil
	case codeRoute:
		c, err := traffic.ForRequest(ctx, owner.TenantID, owner.UserID)
		if err != nil {
			return "", err
		}
		if c.Class == traffic.DrillShadow {
			// A shadow VM only computes locally. Each nested tool has its own receipt.
			return api.ReadOnly, nil
		}
		return api.ExternalMutation, nil // only its journaled inner calls know their effects
	}
	switch name {
	case "memory_search", "search_memory", "get_task_status", "inspect_skill_script", "read_artifact", "ask_user":
		return api.ReadOnly, nil
	case "plan_write", "plan_update", "spawn_swarm", "save_memory", "spawn_subagent", "load_skills", "unload_skills", "search_tools":
		return api.Idempotent, nil
	default:
		comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
		if err != nil {
			return "", err
		}
		if comp.Class == traffic.DrillShadow {
			if fixture, ok := h.cfg.ShadowTools.Definition(name); ok {
				return fixture.Effect, nil
			}
			return api.ExternalMutation, nil
		}
		return tools.EffectOf(ctx, h.cfg.Tools, owner, name)
	}
}

func (s *runStep) parkTool(c providers.ToolCall, confirmable bool) error {
	s.clearInteraction()
	reason := reconciliationRequired
	// The device reserves an exec call durably before starting the process.
	// A lost completion needs reconciliation and a fresh call for any retry.
	if confirmable && c.Name != "edge_exec_command" {
		reason = store.UncertainSideEffect
	}
	return s.waitInteraction(s.effectiveCall(c), reason)
}

func (s *runStep) prepareTool(ctx context.Context, c providers.ToolCall) error {
	route := toolRoute(c.Name)
	key := api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, c.ID)
	hash := toolFingerprint(c)
	if s.c.ToolIntent == nil && s.c.IntentEpoch == 0 {
		class, err := s.dispatchClass(ctx, c)
		if err != nil {
			return err
		}
		reason := s.h.approvalForCall(ctx, s.profile, s.effectiveCall(c), class)
		if reason == "" && class == api.ReadOnly && repeatsPage(ctx, s.effectiveCall(c)) {
			reason = repeatedPageReason
		}
		if s.h.interactive && reason != "" && (s.c.Decision == nil || s.c.DecisionClass != class) {
			s.c.DecisionClass = class
			return s.waitInteraction(s.effectiveCall(c), reason)
		}
		if err := chargeTool(ctx, key); err != nil {
			return err
		}
		intent := &dispatchIntent{Class: class, Route: route, Key: key, RequestHash: hash}
		if c.Name == "edge_exec_command" {
			if !s.exactEdgeApproval(c) {
				return api.ErrForbidden
			}
			intent.EdgeApprovalID = s.c.Decision.InteractionID
		}
		s.consumeToolDecision(ctx)
		if videoCall(s.effectiveCall(c)) {
			intent.MediaStartedUnix = time.Now().Unix()
			if s.h.cfg.Media == nil {
				return api.ErrForbidden
			}
			intent.MediaRoute, err = s.h.cfg.Media.VideoRoute(ctx, s.session, s.effectiveCall(c))
			if err != nil {
				return err
			}
		}
		if c.Name == "run_skill_script" {
			registry, ok := s.h.skillRegistry(s.profile).(interface {
				ScriptDigest(context.Context, []string, providers.ToolCall) (string, error)
			})
			if !ok {
				return fmt.Errorf("%w: skill bundle unavailable", api.ErrInvalid)
			}
			intent.BundleDigest, err = registry.ScriptDigest(ctx, s.profile.SkillNames, s.effectiveCall(c))
			if err != nil {
				return err
			}
			if !skillbundle.ValidDigest(intent.BundleDigest) {
				return api.ErrInvalid
			}
		}
		s.c.ToolIntent = intent
		s.c.IntentEpoch = s.run.LeaseEpoch
		return s.commit(ctx, store.RunStep{Status: store.RunRunning}, []RuntimeEvent{s.started(c)})
	}

	// Persisted intents are validated against the original model turn before
	// lease acquisition or any tool RPC.
	i := *s.c.ToolIntent
	approved := s.c.Decision != nil && s.c.UncertainInnerIndex == nil && s.matchesDecision(c) && (s.c.Decision.Decision == store.Approve || s.c.Decision.Decision == store.ModifyAndApprove)
	// An outstanding effect cannot inherit new replay permissions from a
	// changed registry entry. Compare before performing even a safe replay.
	class, err := s.dispatchClass(ctx, c)
	if err != nil {
		return err
	}
	if i.Class != class {
		return s.parkTool(c, false)
	}
	if i.Class == api.ExternalMutation && i.Route != codeRoute && !approved {
		if c.Name == "generate_media" && s.h.cfg.Media != nil {
			if _, ok, err := s.h.cfg.Media.Completed(ctx, s.session, s.effectiveCall(c), key); err != nil {
				return err
			} else if ok {
				return nil
			}
		}
		return s.parkTool(c, true)
	}
	if approved {
		if c.Name == "edge_exec_command" {
			return s.parkTool(c, false)
		}
		if err := chargeTool(ctx, key+":"+s.c.Interaction.InteractionID); err != nil {
			return err
		}
		s.c.IntentEpoch = s.run.LeaseEpoch
		s.consumeToolDecision(ctx)
		return s.commit(ctx, store.RunStep{Status: store.RunRunning}, []RuntimeEvent{s.started(c)})
	}
	return nil
}

func (c runCheckpoint) validatePhase(runID string) error {
	if c.ModelRoute != (providers.RoutingDecision{}) && (!c.started() || !c.ModelRoute.Valid()) {
		return errInvalidCheckpoint
	}
	if c.OriginSeq != 0 && (c.ModelStep < 1 || len(c.WindowSeqs) == 0) {
		return errInvalidCheckpoint
	}
	if len(c.SwarmResult) > 0 && (c.Phase != phaseDispatching || c.NextCall < 0 || c.NextCall >= len(c.Calls) || c.Calls[c.NextCall].Name != "spawn_swarm") {
		return errInvalidCheckpoint
	}
	switch c.Phase {
	case phaseCommitted:
		if len(c.Calls) == 0 && c.NextCall == 0 && c.IntentEpoch == 0 && c.ToolIntent == nil && c.JobID == "" {
			return nil
		}
	case phaseModelSaved:
		if c.started() && c.NextCall >= 0 && c.NextCall < len(c.Calls) && c.IntentEpoch == 0 && c.ToolIntent == nil && c.JobID == "" {
			return nil
		}
	case phaseDispatching:
		if !c.started() || c.NextCall < 0 || c.NextCall >= len(c.Calls) || c.ToolIntent == nil || c.IntentEpoch == 0 {
			break
		}
		i, call := c.ToolIntent, c.Calls[c.NextCall]
		routeOK := i.Route == toolRoute(call.Name)
		digestOK := i.BundleDigest == ""
		if i.Route == shadowRoute {
			// This route records an inert fixture receipt and never opens a
			// live skill, media or job endpoint. tool checks the actual owner.
			routeOK = call.Name != "run_tool_script" && i.MediaRoute == "" && i.MediaStartedUnix == 0 && c.JobID == ""
		} else if call.Name == "run_skill_script" {
			digestOK = skillbundle.ValidDigest(i.BundleDigest)
		}
		if call.ID != "" && call.Name != "" && i.Class.Valid() && routeOK && i.RequestHash == toolFingerprint(call) &&
			i.Key == api.ToolIdempotencyKey(runID, c.ModelStep, call.ID) && digestOK {
			return nil
		}
	}
	return errInvalidCheckpoint
}
