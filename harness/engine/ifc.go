package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type ifcCatalogKey struct{}

func interopTainted(ctx context.Context) bool {
	return harness.UntrustedInterop(ctx) || slices.Contains(ifc.Snapshot(ctx).TaintSources, harness.InteropSource)
}

type ifcCatalog struct {
	mu       sync.RWMutex
	external map[string]bool
}

func startIFC(ctx context.Context, p HarnessProfile, state ifc.State, step int, save func(context.Context, ifc.State) error) (context.Context, error) {
	ctx, err := ifc.WithTracker(ctx, state, step, save)
	if err != nil {
		return ctx, err
	}
	ctx = context.WithValue(ctx, ifcCatalogKey{}, &ifcCatalog{external: make(map[string]bool)})
	return ctx, ifc.Seed(ctx, nil, p.AllowedEgressDomains)
}

// Catalog metadata comes from the deployment and the authorized Agent. Never
// consult the model's tool arguments to determine a result's provenance.
func registerIFCSources(ctx context.Context, defs []providers.ToolDefinition) {
	catalog, _ := ctx.Value(ifcCatalogKey{}).(*ifcCatalog)
	if catalog == nil {
		return
	}
	catalog.mu.Lock()
	defer catalog.mu.Unlock()
	for _, d := range defs {
		if d.UntrustedOutput {
			catalog.external[d.Name] = true
		}
	}
}

func ifcToolSource(ctx context.Context, name string) string {
	switch name {
	case "web_search", "web_fetch", "read_artifact", "get_task_status", "spawn_swarm", "computer_desktop_snapshot":
		return name
	case "run_tool_script":
		if ifc.Snapshot(ctx).IsTainted {
			return name
		}
	}
	if strings.HasPrefix(name, "computer_browser_") || strings.HasPrefix(name, "browser_") {
		return name
	}
	if catalog, _ := ctx.Value(ifcCatalogKey{}).(*ifcCatalog); catalog != nil {
		catalog.mu.RLock()
		external := catalog.external[name]
		catalog.mu.RUnlock()
		if external {
			return name
		}
	}
	return ""
}

func observeIFCOutput(ctx context.Context, name string, raw json.RawMessage) error {
	if name == "web_search" {
		return ifc.ObserveSearch(ctx, string(raw))
	}
	if source := ifcToolSource(ctx, name); source != "" {
		return ifc.Observe(ctx, source)
	}
	return nil
}

func highImpact(name string, class api.SideEffectClass) bool {
	if class == api.ExternalMutation {
		return true
	}
	switch name {
	case "schedule_wakeup", "cancel_wakeup", "create_cron_trigger", "spawn_subagent", "spawn_swarm",
		"computer_exec", "computer_terminal", "computer_install", "computer_write_file", "computer_delete_file",
		"edge_exec", "edge_shell", "edge_write_file", "edge_delete_file", "edge_exec_command", "edge_expose_port", "shell", "shell_command", "run_shell_command",
		"computer_browser_click", "computer_browser_type", "computer_browser_select", "computer_browser_press", "computer_browser_download",
		"computer_browser_hover", "computer_browser_scroll", "computer_desktop_action", "run_skill_script", "expose_port":
		return true
	}
	return false
}

// checkIFC is called after authorization and before the ordinary approval and
// side effect machinery. Script containers are checked at each inner call.
func (h *DynamicHarness) checkIFC(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) (string, error) {
	comp, err := toolCompartment(ctx, s)
	if err != nil {
		return "", err
	}
	ctx, err = traffic.WithContext(ctx, comp)
	if err != nil {
		return "", err
	}
	e := hookEvent(ctx, s)
	e.ToolName = c.Name
	var reason string
	err = h.chain().BeforeTool(ctx, e, p.disabledMiddleware, func(owned context.Context) error {
		var checkErr error
		reason, checkErr = h.enforceIFC(owned, s, p, defs, c)
		return checkErr
	})
	return reason, err
}

func (h *DynamicHarness) enforceIFC(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) (string, error) {
	state := ifc.Snapshot(ctx)
	if err := ifc.Err(ctx); err != nil {
		return "", fmt.Errorf("%w: %w", errCheckpointIO, err)
	}
	if !state.IsTainted || c.Name == "run_tool_script" {
		return "", nil
	}
	var def providers.ToolDefinition
	for _, d := range defs {
		if d.Name == c.Name {
			def = d
			break
		}
	}
	_, registeredRemote := p.remoteTools[c.Name]
	remote := def.RemoteHTTP || p.remoteTools[c.Name].Type == api.RemoteHTTP
	workflow, err := h.workflow(ctx, p, c)
	if err != nil {
		return "", err
	}
	// A search result grants a single exact URL. A workflow requires every
	// declared domain because it can navigate through several paths.
	unknownDomain := workflow != nil && slices.ContainsFunc(workflow.manifest.TargetDomains, func(domain string) bool {
		return !slices.Contains(state.TrustedDomains, domain)
	})
	riskyDestination := state.RiskyEgress(c.Name, c.Arguments)
	if c.Name == "computer_desktop_action" && !def.RemoteHTTP && !registeredRemote {
		// The isolated evaluation registry targets a disposable desktop with no
		// network. Its actions still go through taint tracking and intent policy.
		if isolated, ok := h.cfg.Tools.(interface{ DesktopEgressIsolated() bool }); ok && isolated.DesktopEgressIsolated() {
			riskyDestination = false
		}
	}
	reason := api.IFCEgressReason
	if !unknownDomain && !riskyDestination && !(remote && state.RiskyRemoteEgress(c.Arguments)) {
		class, err := h.toolClass(ctx, s.Owner, p, c.Name)
		if err != nil {
			return "", err
		}
		if !highImpact(c.Name, class) {
			return "", nil
		}
		reason = api.IFCIntentReason
		verifier := h.cfg.Verifier
		if shadow, err := shadowTool(ctx, s, ""); err != nil {
			return "", err
		} else if shadow {
			verifier = h.cfg.ShadowVerifier
		}
		if p.IFCPolicy == api.IFCCleanRoom && !interopTainted(ctx) && verifier != nil && def.Name != "" {
			prompts := ifc.OwnerPrompts(ctx)
			if len(prompts) > 0 {
				aligned, err := verifier.Verify(ctx, prompts, ifc.Proposal{Name: def.Name, Description: def.Description, Arguments: c.Arguments})
				if ctx.Err() != nil {
					return "", ctx.Err()
				}
				if err == nil && aligned {
					return "", nil
				}
			}
		}
	}
	// The intent setting cannot relax the deterministic destination guard.
	if reason == api.IFCIntentReason && p.IFCPolicy == api.IFCAuditOnly && !p.BlockUnaligned && !interopTainted(ctx) {
		telemetry.RecordIFCAudit(ctx, reason)
		return "", nil
	}
	if p.BlockUnaligned {
		telemetry.RecordIFCBlock(ctx, reason)
		return "", ifc.ErrBlockedByIFCPolicy
	}
	return reason, nil
}
