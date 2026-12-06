package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"golang.org/x/sync/errgroup"
)

const deferredForGuidance = `{"status":"DEFERRED_FOR_SKILL_GUIDANCE","message":"Read the loaded skill guidance and reissue this call with updated arguments on the next step."}`

func validateCalls(calls []providers.ToolCall) error {
	seen := make(map[string]bool, len(calls))
	for _, c := range calls {
		if c.ID == "" || c.Name == "" || seen[c.ID] {
			return fmt.Errorf("%w: invalid or duplicate tool call ID", api.ErrInvalid)
		}
		seen[c.ID] = true
	}
	return nil
}

func parseArgs(s string, v any) error {
	d := json.NewDecoder(strings.NewReader(s))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("%w: tool arguments: %v", api.ErrInvalid, err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing tool arguments", api.ErrInvalid)
	}
	return nil
}

func (h *DynamicHarness) available(ctx context.Context, s harness.Session, p HarnessProfile) ([]providers.ToolDefinition, error) {
	defs, _, err := h.listAvailable(ctx, s, p, nil)
	return defs, err
}

func (h *DynamicHarness) listAvailable(ctx context.Context, s harness.Session, p HarnessProfile, denied map[string]bool) (defs, registered []providers.ToolDefinition, err error) {
	comp, err := toolCompartment(ctx, s)
	if err != nil {
		return nil, nil, err
	}
	shadow := comp.Class == traffic.DrillShadow
	if p.grants(media.Name) {
		if def, ok := h.cfg.Media.Definition(ctx.Value(durablePlanKey{}) == true); ok {
			defs = append(defs, def)
		}
	}
	if h.cfg.EdgeDispatch != nil && h.cfg.EdgeBinding != nil && edgeSession(s, p) {
		if r, active := ctx.Value(edgeRunKey{}).(edgeRunContext); active {
			for _, def := range edgeDefinitions {
				op := edge.ToolOperation(def.Name)
				allowed := r.Capabilities.Allows(op, 0) || op == edge.Preview && len(r.Capabilities.PreviewPorts) != 0
				if p.grants(def.Name) && allowed && (op != edge.Exec || h.interactive) {
					defs = append(defs, def)
				}
			}
		}
	}
	if h.cfg.Wakeups != nil && ctx.Value(wakeupRunKey{}) == true {
		for _, d := range wakeupTools {
			if p.grants(d.Name) {
				defs = append(defs, d)
			}
		}
	}
	if h.cfg.Tools != nil || shadow {
		var all []providers.ToolDefinition
		var err error
		if shadow {
			// A live MCP tools/list can start a worker or open a socket.
			all = h.shadowDefinitions()
		} else if source, ok := h.cfg.Tools.(interface {
			ListForServers(context.Context, api.Scope, []string) ([]providers.ToolDefinition, error)
		}); ok && p.scoped {
			all, err = source.ListForServers(ctx, s.Owner, p.mcpServers)
		} else {
			all, err = h.cfg.Tools.List(ctx, s.Owner)
		}
		if err != nil {
			return nil, nil, err
		}
		for _, t := range all {
			if _, remote := p.remoteTools[t.Name]; shadow && remote {
				continue
			}
			if _, compiled := h.cfg.ToolPacks.Effect(t.Name); shadow && compiled {
				continue
			}
			if (t.Name == "expose_port" || t.Name == "list_ports") && ctx.Value(previewRunKey{}) != true {
				continue
			}
			if _, shadowed := p.remoteTools[t.Name]; shadowed {
				return nil, nil, fmt.Errorf("%w: remote tool conflicts with registered tool %q", api.ErrInvalid, t.Name)
			}
			if p.grants(t.Name) && !builtin(t.Name) {
				registered = append(registered, t)
			} else if denied != nil && !p.grants(t.Name) {
				denied[strings.ToLower(t.Name)] = true
			}
		}
		defs = append(defs, registered...)
	}
	for _, def := range h.cfg.ToolPacks.Definitions() {
		if _, conflict := p.remoteTools[def.Name]; conflict {
			return nil, nil, api.ErrConflict
		}
		if p.grants(def.Name) {
			defs = append(defs, def)
		} else if denied != nil {
			denied[strings.ToLower(def.Name)] = true
		}
	}
	for _, tool := range p.remoteTools {
		if p.grants(tool.Name) && h.cfg.BusinessTools != nil && h.cfg.BusinessTools.Allows(s, tool) && ctx.Value(interactiveRunKey{}) == true {
			defs = append(defs, providers.ToolDefinition{
				Name: tool.Name, Description: tool.Description, Parameters: tool.ParametersSchema,
				UntrustedOutput: tool.UntrustedOutput, RemoteHTTP: tool.Type == api.RemoteHTTP,
			})
		} else if denied != nil {
			denied[strings.ToLower(tool.Name)] = true
		}
	}
	if h.swarmEnabled() && ctx.Value(swarmTurnKey{}) == true && p.grants("spawn_swarm") && h.canDelegate(s) && len(p.HandoffAgentIDs) > 0 {
		defs = append(defs, swarmDefinition(defcon.Current().Fanout(h.cfg.MaxSwarmFanout), p.HandoffAgentIDs))
	}
	if ctx.Value(durablePlanKey{}) == true && h.canvasStore() != nil {
		for _, def := range canvasDefinitions {
			if p.grants(def.Name) {
				defs = append(defs, def)
			}
		}
	}
	if ctx.Value(durablePlanKey{}) == true {
		for _, d := range planTools {
			if p.grants(d.Name) {
				defs = append(defs, d)
			}
		}
	}
	if p.grants("spawn_subagent") && h.canDelegate(s) && (!p.implicitSpawn || h.cfg.Durable != nil || h.cfg.SpawnRemote != nil) {
		description := "Delegate a task to an independent worker session."
		if len(p.HandoffAgentIDs) > 0 {
			description += " Available specialist agent IDs: " + strings.Join(p.HandoffAgentIDs, ", ") + "."
		}
		defs = append(defs, providers.ToolDefinition{Name: "spawn_subagent", Description: description, Parameters: spawnDefinition()})
	}
	if p.grants("get_task_status") && h.canDelegate(s) && (h.cfg.Durable != nil || h.cfg.CallTaskLookup != nil) {
		defs = append(defs, callTaskDefinition)
	}
	memory := h.sessionMemory(s)
	if canReadMemory(p) && memory != nil && s.Topology != "GROUP" {
		for _, name := range []string{"search_memory", "memory_search"} {
			if p.grants(name) {
				defs = append(defs, providers.ToolDefinition{Name: name, Description: "Find active facts and preferences. Request superseded history for previous values.", Parameters: json.RawMessage(`{"type":"object","required":["query"],"properties":{"query":{"type":"string","minLength":1,"maxLength":512},"include_superseded_history":{"type":"boolean"}},"additionalProperties":false}`)})
			}
		}
	}
	if memory != nil && p.grants("save_memory") && canReadMemory(p) {
		defs = append(defs, saveMemoryDefinition)
	}
	if skills := h.skillRegistry(p); skills != nil {
		for _, d := range skills.Definitions(p.SkillNames) {
			if p.grants(d.Name) {
				defs = append(defs, d)
			}
		}
		if p.grants("unload_skills") && len(p.SkillNames) > 0 {
			defs = append(defs, unloadDefinition)
		}
	}
	if p.grants("read_artifact") && h.cfg.Artifacts != nil {
		defs = append(defs, artifacts.Definition())
	}
	if err := h.mountDelegationSchemas(ctx, s.Owner, p, defs); err != nil {
		return nil, nil, err
	}
	registerIFCSources(ctx, defs)
	return defs, registered, nil
}

func (h *DynamicHarness) addCodeMode(s harness.Session, p HarnessProfile, defs []providers.ToolDefinition) ([]providers.ToolDefinition, error) {
	if p.CodeModeEnabled && p.grants("run_tool_script") && h.cfg.CodeMode != nil {
		capabilities := h.bindOrdinary(s, p, defs)
		signatures, err := codemode.Signatures(capabilities)
		if err != nil {
			return nil, err
		}
		defs = append(defs, providers.ToolDefinition{Name: "run_tool_script", Description: "Run bounded JavaScript with these authorized tools:\n" + signatures, Parameters: json.RawMessage(`{"type":"object","required":["script"],"properties":{"script":{"type":"string"}},"additionalProperties":false}`)})
	}
	return defs, nil
}

func builtin(name string) bool {
	if name == media.Name {
		return true
	}
	if canvasTool(name) || wakeupTool(name) || edge.ToolOperation(name) != "" {
		return true
	}
	switch name {
	case "plan_write", "plan_update", "spawn_swarm", "ask_user", "spawn_subagent", "get_task_status", "load_skills", "inspect_skill_script", "run_skill_script", "run_tool_script", "save_memory", "memory_search", "search_memory", "search_tools", "unload_skills", "read_artifact":
		return true
	}
	return false
}

func (h *DynamicHarness) bindOrdinary(s harness.Session, p HarnessProfile, defs []providers.ToolDefinition) map[string]codemode.Tool {
	out := map[string]codemode.Tool{}
	for _, d := range defs {
		// A preview opens a UI pane. Its receipt and pane event are committed
		// at the boundary of the model's explicit tool call.
		if d.Name == "expose_port" || d.Name == "edge_expose_port" || d.Name == "edge_exec_command" {
			continue
		}
		_, remote := p.remoteTools[d.Name]
		_, compiled := h.cfg.ToolPacks.Effect(d.Name)
		_, fixture := h.cfg.ShadowTools.Definition(d.Name)
		if !p.grants(d.Name) || (edge.ToolOperation(d.Name) == "" && d.Name != media.Name && d.Name != "search_memory" && d.Name != "memory_search" && d.Name != "read_artifact" && (builtin(d.Name) || h.cfg.Tools == nil && !remote && !compiled && !fixture)) {
			continue
		}
		out[d.Name] = codemode.Tool{Description: d.Description, Parameters: d.Parameters, Invoke: func(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
			raw, err := h.invoke(ctx, s, harness.SessionEvent{}, p, []providers.ToolDefinition{d}, providers.ToolCall{ID: uuid(), Name: d.Name, Arguments: string(args)})
			if err != nil {
				return nil, err
			}
			noteTool(ctx, d.Name)
			return h.inline(ctx, s, d.Name, raw)
		}}
	}
	return out
}

// Native tool calls and code-mode invocations share authorization, telemetry,
// and the same registry adapter for tool-specific argument validation.
func (h *DynamicHarness) operational(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	if !p.grants(c.Name) || builtin(c.Name) {
		return nil, api.ErrUnauthorizedForAgent
	}
	if err := s.Owner.Validate(); err != nil {
		return nil, err
	}
	if spec, ok := p.remoteTools[c.Name]; ok {
		if h.cfg.BusinessTools == nil || !h.cfg.BusinessTools.Allows(s, spec) {
			return nil, api.ErrUnauthorizedForAgent
		}
		key := api.ToolIdempotencyKeyFromContext(ctx)
		if key == "" {
			return nil, fmt.Errorf("%w: remote tool requires a durable dispatch", api.ErrForbidden)
		}
		id := tools.HTTP
		if spec.Type == api.RemoteGRPC {
			id = tools.GRPC
		}
		return h.cfg.ToolPacks.Dispatch(ctx, id, s.Owner, c, func(active context.Context) (json.RawMessage, error) {
			return h.invokeBusinessTool(active, s, p, c, spec, key)
		})
	}
	if _, ok := h.cfg.ToolPacks.Effect(c.Name); ok {
		return h.cfg.ToolPacks.Invoke(ctx, s.Owner, c)
	}
	if h.cfg.Tools == nil {
		return nil, errors.New("tool registry unavailable")
	}
	id := tools.Go
	if strings.HasPrefix(c.Name, "mcp_") {
		id = tools.MCP
	}
	return h.cfg.ToolPacks.Dispatch(ctx, id, s.Owner, c, func(active context.Context) (json.RawMessage, error) {
		return h.cfg.Tools.Invoke(active, s.Owner, c)
	})
}

func (h *DynamicHarness) execute(ctx context.Context, s harness.Session, origin harness.SessionEvent, p HarnessProfile, defs []providers.ToolDefinition, calls []providers.ToolCall) ([]json.RawMessage, error) {
	return h.executeBatch(ctx, s, origin, p, defs, calls, new(boundary.ToolFailureStreak))
}

func (h *DynamicHarness) executeBatch(ctx context.Context, s harness.Session, origin harness.SessionEvent, p HarnessProfile, defs []providers.ToolDefinition, calls []providers.ToolCall, streak *boundary.ToolFailureStreak) ([]json.RawMessage, error) {
	barrier, err := h.chain().SkillBarrier(ctx, calls)
	if err != nil {
		return nil, err
	}
	// The model proposed siblings together. A script, however, chooses its
	// next inner call after seeing the previous result. Enter each script
	// with the streak accumulated through the preceding siblings.
	var results []json.RawMessage
	for len(calls) > 0 {
		n := len(calls)
		if !barrier {
			if i := slices.IndexFunc(calls, func(c providers.ToolCall) bool { return c.Name == "run_tool_script" }); i >= 0 {
				n = max(i, 1)
			}
		}
		out, err := h.executeGroup(ctx, s, origin, p, defs, calls[:n], streak, barrier)
		if err != nil {
			var f *fault.Fault
			if errors.As(err, &f) && f.Category() == fault.InternalInvariant {
				return nil, fault.ReportInvariant(ctx, f, faultTraceID(ctx), telemetry.ReportPanic)
			}
			return nil, err
		}
		results = append(results, out...)
		calls = calls[n:]
	}
	return results, nil
}

func (h *DynamicHarness) executeGroup(ctx context.Context, s harness.Session, origin harness.SessionEvent, p HarnessProfile, defs []providers.ToolDefinition, calls []providers.ToolCall, streak *boundary.ToolFailureStreak, barrier bool) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, len(calls))
	// A complete provider batch was proposed before any sibling produced an
	// outcome. Execute it with bounded fan-out and observe results in model
	// order before admitting the next model step.
	events := make([]toolObservations, len(calls))
	g, active := errgroup.WithContext(ctx)
	g.SetLimit(p.MaxToolConcurrency)
	for i := range calls {
		c := calls[i]
		if barrier && c.Name != "load_skills" {
			out[i] = json.RawMessage(deferredForGuidance)
			continue
		}
		g.Go(func() (taskErr error) {
			defer fault.Recover(active, faultTraceID(active), telemetry.ReportPanic, &taskErr)
			var used []string
			notes := &events[i]
			notes.streak = *streak
			callCtx := context.WithValue(context.WithValue(active, notesKey{}, &used), toolObservationsKey{}, notes)
			result, err := h.invoke(callCtx, s, origin, p, defs, c)
			if e := quotaToolFailure(active, err); e != nil {
				return e
			}
			if err != nil {
				if active.Err() != nil {
					return active.Err()
				}
				if errors.Is(err, errCheckpointIO) || errors.Is(err, errToolRetryLimit) {
					return err
				}
				f := toolFault(err)
				auditToolBlock(callCtx, f)
				if !selfCorrectable(f) {
					return f
				}
				result = toolFeedback(callCtx, f)
			} else {
				h.recordActivity(callCtx, p, c, result, used, c.Name != "run_tool_script")
			}
			if len(notes.events) == 0 {
				notes.events = append(notes.events, invocationOutcome{call: c, failed: err != nil})
			}
			if !json.Valid(result) {
				return fault.New(fault.InternalInvariant, nil)
			}
			out[i], err = h.inline(active, s, c.Name, result)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for _, group := range events {
		for _, obs := range group.events {
			if streak.Record(obs.call.Name, obs.call.Arguments, obs.failed) {
				return nil, errToolRetryLimit
			}
		}
	}
	return out, nil
}

// Provider call IDs can contain arbitrary text even when the tool is valid.
func toolCallDigest(id string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(id))) }

func (h *DynamicHarness) invoke(ctx context.Context, s harness.Session, origin harness.SessionEvent, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) (result json.RawMessage, invokeErr error) {
	ctx = harness.WithToolSession(ctx, s)
	ctx = skills.WithComputerAccess(ctx, p.ComputerAccess)
	start := time.Now()
	// Retain a receipt for rejected calls without copying a model-supplied
	// name into operational logs before it matches an authorized definition.
	name := "rejected"
	defer func() {
		h.cfg.Logger.InfoContext(ctx, "tool invocation", "session_id", s.ID, "call_sha256", toolCallDigest(c.ID), "name", name, "duration", time.Since(start), "success", invokeErr == nil)
	}()
	defer fault.Recover(ctx, faultTraceID(ctx), telemetry.ReportPanic, &invokeErr)
	if err := h.authorize(ctx, s, p, defs, c); err != nil {
		return nil, err
	}
	name = c.Name
	intercept, err := shadowTool(ctx, s, c.Name)
	if err != nil {
		return nil, err
	}
	if intercept {
		class, err := h.toolClass(ctx, s.Owner, p, c.Name)
		if err != nil {
			return nil, err
		}
		scope := harness.ToolRunID(ctx)
		if scope == "" {
			scope = s.ID + ":" + origin.ID
		}
		step, _ := ctx.Value(modelStepKey{}).(int)
		key := api.ToolIdempotencyKey(scope, step, c.ID)
		if err := chargeTool(ctx, key); err != nil {
			return nil, err
		}
		return h.shadowInvocation(ctx, s, p, defs, c, class, key, nil)
	}
	if permit, durable := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization); durable {
		if permit.call != c {
			return nil, api.ErrForbidden
		}
		class, err := h.toolClass(ctx, s.Owner, p, c.Name)
		if err != nil {
			return nil, err
		}
		if permit.class != class {
			return nil, errToolClassChanged
		}
		if err := h.cfg.Durable.CheckRunLease(ctx, permit.run); err != nil {
			return nil, err
		}
	} else {
		// Synchronous turns and live calls cannot park a durable interaction.
		// Never run the effect if it would require a security decision.
		reason, err := h.checkIFC(ctx, s, p, defs, c)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			telemetry.RecordIFCBlock(ctx, reason)
			return nil, ifc.ErrBlockedByIFCPolicy
		}
		class, err := h.toolClass(ctx, s.Owner, p, c.Name)
		if err != nil {
			return nil, err
		}
		if h.interactive {
			if h.approvalForCall(ctx, p, c, class) != "" {
				return nil, fmt.Errorf("%w: tool requires approval in a durable run", api.ErrForbidden)
			}
		}
		if err := chargeTool(ctx, uuid()); err != nil {
			return nil, err
		}
		finish, err := h.mutation(ctx, s, class, "")
		if err != nil {
			return nil, err
		}
		defer finish()
		defer h.afterTool(ctx, s, p, c.Name)
		// Durable dispatch already owns its span, including the job and
		// journal paths that do not pass through this synchronous handler.
		if telemetry.Enabled() {
			active, span := startTool(ctx, s, c)
			defer telemetry.TimeStage(ctx, s.AgentID, telemetry.StageTool)()
			ctx = active
			defer func() {
				toolOutput(span, c.Name, result)
				telemetry.End(span, invokeErr)
			}()
		}
	}
	// Record provenance before inline truncation, memoization or returning
	// bytes to the VM. Never seed search evidence from an error body.
	defer func() {
		raw := result
		if invokeErr != nil {
			raw = nil
		}
		if err := observeIFCOutput(ctx, c.Name, raw); err != nil {
			result, invokeErr = nil, err
		}
	}()
	if raw, err := h.joinRead(ctx, s, p, defs, c); raw != nil || err != nil {
		return raw, err
	}
	switch c.Name {
	case media.Name:
		if h.cfg.Media == nil {
			return nil, api.ErrUnauthorizedForAgent
		}
		key := api.ToolIdempotencyKeyFromContext(ctx)
		if key == "" {
			key = api.ToolIdempotencyKey(s.ID+":"+origin.ID, 0, c.ID)
		}
		return h.cfg.Media.Generate(h.mediaDispatchContext(ctx, s, p), s, c, key)
	case "edge_list_files", "edge_read_file", "edge_write_file", "edge_delete_file", "edge_exec_command", "edge_expose_port":
		return h.invokeEdge(ctx, s, p, c)
	case "get_task_status":
		var q struct {
			SessionID string `json:"session_id"`
		}
		if err := parseArgs(c.Arguments, &q); err != nil {
			return nil, err
		}
		status, err := h.CallTaskStatus(ctx, s, q.SessionID)
		if err != nil {
			return nil, err
		}
		return json.Marshal(status)
	case "read_artifact":
		return h.readArtifact(ctx, s, c.Arguments)
	case "search_tools":
		return searchTools(ctx, c.Arguments)
	case "unload_skills":
		var q struct {
			Skills []string `json:"skills"`
		}
		if err := parseArgs(c.Arguments, &q); err != nil {
			return nil, err
		}
		for _, name := range q.Skills {
			if !slices.Contains(p.SkillNames, name) {
				return nil, api.ErrUnauthorizedForAgent
			}
		}
		return json.Marshal(map[string]any{"status": "OK", "unloaded": q.Skills})
	case "save_memory":
		return h.saveMemory(ctx, s, origin, p, c)
	case "search_memory", "memory_search":
		return h.memoryTool(ctx, s, p, c)
	case "spawn_subagent":
		var req SpawnRequest
		if err := parseArgs(c.Arguments, &req); err != nil {
			return nil, err
		}
		req.OperationID = c.ID
		if key := api.ToolIdempotencyKeyFromContext(ctx); key != "" {
			req.OperationID = key
		}
		if h.cfg.SpawnRemote != nil {
			child := harness.Session{ID: dispatchID("child", s.ID, origin.ID, req.OperationID), AgentID: s.AgentID, AgentVersion: s.AgentVersion, DotID: s.DotID, Owner: s.Owner, Kind: harness.Task, ParentSessionID: s.ID, SpawnedFromEventID: origin.ID}
			target, err := h.delegationTarget(ctx, &child, p, req.TargetAgentID)
			if err != nil {
				return nil, err
			}
			req.Overrides, err = delegatedOverrides(target, p, req.TargetAgentID, req.Overrides)
			if err != nil {
				return nil, err
			}
		}
		spawn := h.Spawn
		if h.cfg.SpawnRemote != nil {
			spawn = h.cfg.SpawnRemote
		}
		child, err := spawn(context.WithValue(ctx, delegationProfileKey{}, p), s, origin, req)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]any{"status": "ACCEPTED", "session_id": child.ID, "agent_id": child.AgentID, "agent_version": child.AgentVersion})
	case "run_tool_script":
		var req struct {
			Script string `json:"script"`
		}
		if err := parseArgs(c.Arguments, &req); err != nil {
			return nil, err
		}
		// The VM deliberately hides host errors. Retain a security stop in
		// the host context even if the script catches a JavaScript exception.
		vmCtx, stop := context.WithCancelCause(ctx)
		defer stop(nil)
		tools := h.bindOrdinary(s, p, defs)
		for name, t := range tools {
			invoke := t.Invoke
			t.Invoke = func(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
				raw, err := invoke(ctx, args)
				if observations, ok := ctx.Value(toolObservationsKey{}).(*toolObservations); ok {
					observations.events = append(observations.events, invocationOutcome{call: providers.ToolCall{Name: name, Arguments: string(args)}, failed: err != nil})
					if observations.streak.Record(name, string(args), err != nil) {
						stop(errToolRetryLimit)
						return nil, errToolRetryLimit
					}
				}
				if err != nil && (toolFault(err).Category() != fault.CognitiveRecoverable || errors.Is(err, errCheckpointIO)) {
					stop(err)
				}
				return raw, err
			}
			tools[name] = t
		}
		result, err := h.cfg.CodeMode.Run(vmCtx, req.Script, tools)
		if cause := context.Cause(vmCtx); cause != nil {
			return nil, cause
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(result)
	case "load_skills", "inspect_skill_script", "run_skill_script":
		return h.cfg.ToolPacks.Dispatch(ctx, tools.Skill, s.Owner, c, func(active context.Context) (json.RawMessage, error) {
			return h.invokeScript(active, s, p, c)
		})
	default:
		return h.operational(ctx, s, p, c)
	}
}

func (h *DynamicHarness) authorize(ctx context.Context, s harness.Session, p HarnessProfile, defs []providers.ToolDefinition, c providers.ToolCall) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.Owner.Validate(); err != nil {
		return err
	}
	if err := h.checkAgentRevision(ctx, s, p); err != nil {
		return err
	}
	index := slices.IndexFunc(defs, func(d providers.ToolDefinition) bool {
		return c.Name == d.Name
	})
	if index < 0 || !p.grants(c.Name) && c.Name != "ask_user" {
		return fmt.Errorf("%w: tool %s is unavailable", api.ErrUnauthorizedForAgent, c.Name)
	}
	if err := h.schemas.validate(defs[index], []byte(c.Arguments)); err != nil {
		return err
	}
	if defcon.Current() >= defcon.SafeReadonly {
		class, err := h.toolClass(ctx, s.Owner, p, c.Name)
		if err != nil {
			return err
		}
		if class == api.ExternalMutation {
			// A verified shadow call writes only its internal cassette receipt.
			intercepted, err := shadowTool(ctx, s, c.Name)
			if err != nil {
				return err
			}
			if !intercepted {
				return fault.Maintenance()
			}
		}
	}
	if edge.ToolOperation(c.Name) != "" {
		if shadow, err := shadowTool(ctx, s, c.Name); shadow || err != nil {
			return err
		}
		return h.checkEdgeBinding(ctx, s, p, c)
	}
	switch c.Name {
	case "load_skills":
		for _, name := range loadNames(c) {
			if h.skillRegistry(p) == nil || !slices.Contains(p.SkillNames, name) {
				return api.ErrUnauthorizedForAgent
			}
		}
	case "run_skill_script", "inspect_skill_script":
		var q struct {
			Skill string `json:"skill"`
		}
		if err := json.Unmarshal([]byte(c.Arguments), &q); err != nil {
			return api.ErrInvalid
		}
		if h.skillRegistry(p) == nil || !slices.Contains(p.SkillNames, q.Skill) || c.Name == "run_skill_script" && (p.SandboxPolicy == api.AgentSandboxNone || p.SandboxPolicy == api.AgentSandboxClientEdge) {
			return api.ErrUnauthorizedForAgent
		}
	}
	if c.Name == "run_skill_script" && (!p.ComputerAccess || p.SandboxPolicy == api.AgentSandboxHybridEdge) {
		var q struct {
			Skill string `json:"skill"`
		}
		_ = json.Unmarshal([]byte(c.Arguments), &q)
		if lanes, ok := h.skillRegistry(p).(interface {
			SandboxFor(string) string
		}); ok && lanes.SandboxFor(q.Skill) == "personal_computer" {
			return api.ErrUnauthorizedForAgent
		}
	}
	if c.Name == "run_skill_script" {
		_, err := h.workflow(ctx, p, c)
		return err
	}
	return nil
}

func (h *DynamicHarness) memoryTool(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	var req struct {
		Query   string `json:"query"`
		History bool   `json:"include_superseded_history"`
	}
	if err := parseArgs(c.Arguments, &req); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Query) == "" || utf8.RuneCountInString(req.Query) > 512 {
		return nil, api.ErrInvalid
	}
	memories, err := h.searchMemories(ctx, s, p, req.Query, req.History)
	if err != nil {
		return nil, err
	}
	type match struct {
		ID           string     `json:"id"`
		Fact         string     `json:"fact"`
		Scope        string     `json:"scope,omitempty"`
		Kind         string     `json:"memory_kind,omitempty"`
		SupersededBy string     `json:"superseded_by_id,omitempty"`
		Retraction   string     `json:"retraction_reason,omitempty"`
		ValidFrom    time.Time  `json:"valid_from,omitzero"`
		ValidTo      *time.Time `json:"valid_to,omitempty"`
		IngestedAt   *time.Time `json:"ingested_at,omitempty"`
		Invalidated  *time.Time `json:"invalidated_at,omitempty"`
	}
	matches := make([]match, 0, len(memories))
	for _, m := range memories {
		matches = append(matches, match{
			ID: m.ID, Fact: m.Fact, Scope: m.Scope, Kind: m.Kind, SupersededBy: m.SupersededByID,
			Retraction: m.RetractionReason, ValidFrom: m.ValidFrom, ValidTo: m.ValidTo,
			IngestedAt: m.IngestedAt, Invalidated: m.InvalidatedAt,
		})
	}
	return json.Marshal(matches)
}
