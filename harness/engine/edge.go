package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Captured at human message admission, separately from user-supplied
// overrides. Retrying a queued run can never pick up a replacement mount.
type edgeRunTarget struct {
	edge.Target
	Capabilities edge.Capabilities `json:"capabilities,omitzero"`
	AgentID      string            `json:"agent_id"`
	AgentVersion int               `json:"agent_version"`
}

type edgeRunKey struct{}
type edgeRunContext struct {
	edge.Target
	Capabilities     edge.Capabilities
	Owner            api.Scope
	SessionID, RunID string
	Epoch            uint64
}

const edgePathSchema = `{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":1024}},"required":["path"],"additionalProperties":false}`

var edgeDefinitions = []providers.ToolDefinition{
	{Name: "edge_list_files", Description: "List a paired workspace directory. Use . for the root.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
	{Name: "edge_read_file", Description: "Read up to 256 KiB from a relative workspace path.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
	{Name: "edge_write_file", Description: "Atomically replace or create a workspace file with UTF-8 content. The device checkpoints the file before the edit.", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":1024},"content":{"type":"string","maxLength":2097152}},"required":["path","content"],"additionalProperties":false}`), UntrustedOutput: true},
	{Name: "edge_delete_file", Description: "Delete one workspace file after a device safety checkpoint.", Parameters: json.RawMessage(edgePathSchema), UntrustedOutput: true},
	{Name: "edge_exec_command", Description: "Request human approval to run an executable with this exact argument vector on the paired device. Use . for the workspace root.", Parameters: json.RawMessage(`{"type":"object","properties":{"argv":{"type":"array","minItems":1,"maxItems":256,"items":{"type":"string"}},"cwd":{"type":"string","minLength":1,"maxLength":1024},"timeout_seconds":{"type":"integer","minimum":1,"maximum":300}},"required":["argv","cwd"],"additionalProperties":false}`), UntrustedOutput: true},
	{Name: "edge_expose_port", Description: "Open a private preview of an allowed loopback HTTP service on the paired device.", Parameters: json.RawMessage(`{"type":"object","properties":{"port":{"type":"integer","minimum":1024,"maximum":65535},"label":{"type":"string","minLength":1,"maxLength":128}},"required":["port"],"additionalProperties":false}`)},
}

func validateEdgeOverride(o RunOverrides) error {
	if o.TargetEdgeDeviceID == "" && o.TargetMountID == "" {
		return nil
	}
	if !edge.ValidBindingID(o.TargetEdgeDeviceID) || !edge.ValidBindingID(o.TargetMountID) {
		return api.ErrInvalid
	}
	return nil
}

func edgeSession(s harness.Session, p HarnessProfile) bool {
	return s.AppID == "" && !strings.HasPrefix(s.Owner.TenantID, "app.") && s.ParentSessionID == "" && p.AgentID == s.AgentID && p.edgePolicy() && slices.ContainsFunc(edgeDefinitions, func(def providers.ToolDefinition) bool { return p.grants(def.Name) })
}

func (h *DynamicHarness) mountCapabilities(ctx context.Context, owner api.Scope, target edge.Target) (edge.Capabilities, error) {
	if h.cfg.EdgeCapabilities == nil {
		return edge.Capabilities{Read: true}, nil
	}
	return h.cfg.EdgeCapabilities(ctx, owner, target)
}

func (h *DynamicHarness) admitEdgeWorkspace(ctx context.Context, s harness.Session, p HarnessProfile, o RunOverrides) (*edgeRunTarget, error) {
	explicit := o.TargetEdgeDeviceID != "" || o.TargetMountID != ""
	if harness.UntrustedInterop(ctx) || !edgeSession(s, p) || h.cfg.EdgeBinding == nil || h.cfg.EdgeDispatch == nil {
		if explicit {
			return nil, api.ErrUnauthorizedForAgent
		}
		return nil, nil
	}
	target, err := h.cfg.EdgeBinding(ctx, s.Owner, s.ID)
	if err != nil {
		return nil, err
	}
	if explicit && (o.TargetEdgeDeviceID != target.DeviceID || o.TargetMountID != target.MountID) {
		return nil, api.ErrForbidden
	}
	if target == (edge.Target{}) {
		return nil, nil
	}
	if !edge.ValidBindingID(target.DeviceID) || !edge.ValidBindingID(target.MountID) {
		return nil, api.ErrForbidden
	}
	caps, err := h.mountCapabilities(ctx, s.Owner, target)
	if err != nil {
		return nil, err
	}
	return &edgeRunTarget{Target: target, Capabilities: caps, AgentID: p.AgentID, AgentVersion: p.AgentVersion}, nil
}

// Only these fields originate from the model. Routing, identity, lease, and
// human approval are supplied by their respective authenticated boundaries.
type edgeToolArgs struct {
	Path           string   `json:"path"`
	Content        string   `json:"content"`
	Argv           []string `json:"argv"`
	Cwd            string   `json:"cwd"`
	TimeoutSeconds int      `json:"timeout_seconds"`
	Port           int      `json:"port"`
	Label          string   `json:"label"`
}

func (h *DynamicHarness) edgeRequest(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (edge.Request, error) {
	r, ok := ctx.Value(edgeRunKey{}).(edgeRunContext)
	if !ok || interopTainted(ctx) || r.Owner != s.Owner || r.SessionID != s.ID || !edgeSession(s, p) || !p.grants(c.Name) || h.cfg.EdgeBinding == nil || h.cfg.EdgeDispatch == nil {
		return edge.Request{}, api.ErrForbidden
	}
	var args edgeToolArgs
	if err := parseArgs(c.Arguments, &args); err != nil {
		return edge.Request{}, err
	}
	q := edge.Request{Owner: s.Owner, SessionID: s.ID, RunID: r.RunID, LeaseEpoch: r.Epoch, DeviceID: r.DeviceID, MountID: r.MountID, AgentID: p.AgentID, AgentVersion: p.AgentVersion, ToolCallID: c.ID, Operation: edge.ToolOperation(c.Name), Path: args.Path}
	if q.Operation == edge.Write {
		q.Content = []byte(args.Content)
	}
	q.Argv, q.Cwd, q.TimeoutSeconds, q.Port = args.Argv, args.Cwd, args.TimeoutSeconds, args.Port
	if !r.Capabilities.Allows(q.Operation, q.Port) {
		return edge.Request{}, api.ErrForbidden
	}
	if q.Operation == edge.Preview && (args.Label != "" && !hands.ValidPreviewLabel(args.Label) || !hands.ValidPreviewPort(args.Port)) {
		return edge.Request{}, api.ErrInvalid
	}
	return q, q.Validate()
}

// The memoized Code Mode path also calls authorize before returning a receipt.
func (h *DynamicHarness) checkEdgeBinding(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) error {
	q, err := h.edgeRequest(ctx, s, p, c)
	if err != nil {
		return err
	}
	current, err := h.cfg.EdgeBinding(ctx, s.Owner, s.ID)
	if err != nil {
		return err
	}
	if current.DeviceID != q.DeviceID || current.MountID != q.MountID {
		return api.ErrForbidden
	}
	caps, err := h.mountCapabilities(ctx, s.Owner, current)
	if err != nil {
		return err
	}
	if !caps.Allows(q.Operation, q.Port) {
		return api.ErrForbidden
	}
	return nil
}

func (h *DynamicHarness) invokeEdge(ctx context.Context, s harness.Session, p HarnessProfile, c providers.ToolCall) (json.RawMessage, error) {
	q, err := h.edgeRequest(ctx, s, p, c)
	if err != nil {
		return nil, err
	}
	if q.Operation == edge.Exec {
		auth, ok := ctx.Value(approvedDispatchKey{}).(dispatchAuthorization)
		if !ok || auth.call != c {
			return nil, api.ErrForbidden
		}
		q.ApprovalID, err = edgeExecutionApproval(auth.run, q)
		if err != nil {
			return nil, err
		}
	}
	result, err := h.cfg.EdgeDispatch(ctx, s.Owner, q)
	if err != nil {
		return nil, err
	}
	if err := result.Validate(q.Operation); err != nil {
		if q.Operation == edge.Write || q.Operation == edge.Delete || q.Operation == edge.Exec {
			return nil, errToolOutcomeUnknown
		}
		return nil, err
	}
	switch q.Operation {
	case edge.Exec:
		return json.Marshal(struct {
			Stdout    string `json:"stdout"`
			Stderr    string `json:"stderr"`
			ExitCode  int    `json:"exit_code"`
			Truncated bool   `json:"truncated"`
		}{string(result.Stdout), string(result.Stderr), result.ExitCode, result.Truncated})
	case edge.Write, edge.Delete:
		if result.Checkpoint.SessionID != q.SessionID || result.Checkpoint.TargetID != q.MountID || result.Checkpoint.RunID != q.RunID {
			return nil, errToolOutcomeUnknown
		}
		return json.Marshal(result)
	case edge.Preview:
		var args edgeToolArgs
		if err := parseArgs(c.Arguments, &args); err != nil {
			return nil, err
		}
		if args.Label == "" {
			args.Label = "Port " + strconv.Itoa(q.Port)
		}
		return json.Marshal(PreviewEvent{PreviewReceipt: hands.PreviewReceipt{SandboxID: hands.OwnerKey(s.Owner), Port: q.Port, Label: args.Label, Visibility: "private"}, DeviceID: q.DeviceID, MountID: q.MountID, AgentID: p.AgentID, AgentVersion: p.AgentVersion})
	case edge.List:
		if result.Entries == nil {
			result.Entries = []edge.Entry{}
		}
		return json.Marshal(struct {
			Entries   []edge.Entry `json:"entries"`
			Truncated bool         `json:"truncated"`
		}{result.Entries, result.Truncated})
	}
	if utf8.Valid(result.Content) {
		return json.Marshal(struct {
			Text      string `json:"text"`
			Truncated bool   `json:"truncated"`
		}{string(result.Content), result.Truncated})
	}
	return json.Marshal(struct {
		Content   []byte `json:"content_base64"`
		Truncated bool   `json:"truncated"`
	}{result.Content, result.Truncated})
}

func (s *runStep) exactEdgeApproval(c providers.ToolCall) bool {
	return s.h.interactive && !s.c.UntrustedReply && !s.c.InteropRestricted && !s.in.UntrustedInterop &&
		s.matchesDecision(c) && s.c.Decision.Decision == store.Approve && s.c.Interaction.Kind == store.InteractionHITL &&
		s.effectiveCall(c).Arguments == c.Arguments && store.SameToolArguments(s.c.Interaction.ProposedArgs, json.RawMessage(c.Arguments))
}

// VerifyEdgeExecutionApproval checks the fenced, committed intent which
// consumed the owner's approval. Both passport issuance and RPC admission
// check the active run lease separately from this immutable command binding.
func VerifyEdgeExecutionApproval(run store.Run, q edge.Request) error {
	expected, err := edgeExecutionApproval(run, q)
	if err != nil || q.ApprovalID != expected {
		return api.ErrForbidden
	}
	return nil
}

func edgeExecutionApproval(run store.Run, q edge.Request) (string, error) {
	if q.Operation != edge.Exec || q.Validate() != nil || run.Status != store.RunRunning ||
		run.Origin != store.OriginUserTurn || run.ID != q.RunID || run.SessionID != q.SessionID || run.Owner != q.Owner || run.LeaseEpoch != q.LeaseEpoch {
		return "", api.ErrForbidden
	}
	var in RunInput
	if json.Unmarshal(run.Input, &in) != nil || in.UntrustedInterop || in.Delegated || in.EdgeWorkspace == nil {
		return "", api.ErrForbidden
	}
	target := in.EdgeWorkspace
	if target.DeviceID != q.DeviceID || target.MountID != q.MountID || !target.Capabilities.Exec || target.AgentID != q.AgentID || target.AgentVersion != q.AgentVersion {
		return "", api.ErrForbidden
	}
	var cp runCheckpoint
	if json.Unmarshal(run.Checkpoint, &cp) != nil || cp.Phase != phaseDispatching || cp.validatePhase(run.ID) != nil ||
		cp.IntentEpoch != q.LeaseEpoch || cp.AgentVersion != q.AgentVersion || cp.InteropRestricted || cp.UntrustedReply ||
		!edge.ValidBindingID(cp.ToolIntent.EdgeApprovalID) || cp.ToolIntent.Route != directRoute || cp.ToolIntent.Class != api.ExternalMutation {
		return "", api.ErrForbidden
	}
	call := cp.Calls[cp.NextCall]
	var args edgeToolArgs
	if call.Name != "edge_exec_command" || call.ID != q.ToolCallID || (cp.EffectiveArgs != "" && cp.EffectiveArgs != call.Arguments) || parseArgs(call.Arguments, &args) != nil ||
		!slices.Equal(args.Argv, q.Argv) || args.Cwd != q.Cwd || args.TimeoutSeconds != q.TimeoutSeconds {
		return "", api.ErrForbidden
	}
	return cp.ToolIntent.EdgeApprovalID, nil
}
