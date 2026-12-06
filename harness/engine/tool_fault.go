package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/trace"
)

var errToolRetryLimit = fault.ToolRetryLimit(errors.New("identical tool failure limit reached"))

// Normalize only model proposals. Human edits, persisted grants and operation
// receipts always go through the strict validator over their exact bytes.
func (h *DynamicHarness) normalizeToolCalls(defs []providers.ToolDefinition, calls []providers.ToolCall) {
	for i, call := range calls {
		n := slices.IndexFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == call.Name })
		if n >= 0 {
			if args, err := h.schemas.Coerce(defs[n], call.Arguments); err == nil {
				calls[i].Arguments = string(args)
			}
		}
	}
}

func toolFault(err error) *fault.Fault {
	var typed *fault.Fault
	if errors.As(err, &typed) {
		return typed
	}
	switch {
	case errors.Is(err, ifc.ErrBlockedByIFCPolicy), errors.Is(err, api.ErrUnauthorizedForAgent):
		return fault.New(fault.PolicyViolation, err)
	case errors.Is(err, codemode.ErrBudget):
		return fault.New(fault.CapacityExhausted, err)
	case errors.Is(err, api.ErrInvalid), errors.Is(err, codemode.ErrScript), errors.Is(err, codemode.ErrTool):
		return fault.New(fault.CognitiveRecoverable, err)
	default:
		return fault.Classify(err)
	}
}

func faultTraceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		return sc.TraceID().String()
	}
	if run := telemetry.CorrelationFrom(ctx).RunID; run != "" {
		return toolCallDigest(run)[:32]
	}
	return fault.RequestTraceID(ctx)
}
func faultEnvelope(ctx context.Context, f *fault.Fault) fault.Envelope {
	return f.Envelope(faultTraceID(ctx))
}

func toolFeedback(ctx context.Context, f *fault.Fault) json.RawMessage {
	e := faultEnvelope(ctx, f)
	if errors.Is(f, ifc.ErrBlockedByIFCPolicy) {
		e.Code, e.Message = "IFC_BLOCKED", ifc.ErrBlockedByIFCPolicy.Error()
	} else if errors.Is(f, api.ErrUnauthorizedForAgent) {
		e.Message = api.ErrUnauthorizedForAgent.Error()
	} else if errors.Is(f, codemode.ErrTool) {
		e.Message = codemode.ErrTool.Error()
	}
	data, _ := json.Marshal(struct {
		fault.Envelope
		Status string `json:"status"`
		Error  string `json:"error"`
	}{e, "ERROR", e.Message})
	return data
}

func selfCorrectable(f *fault.Fault) bool {
	switch f.Category() {
	case fault.CognitiveRecoverable, fault.PolicyViolation, fault.ClientInvalid:
		return true
	default:
		return false
	}
}

// Telemetry receives a fixed decision label. The scoped tool/interaction
// event is also committed under the run's lease and session head.
func auditToolBlock(ctx context.Context, f *fault.Fault) {
	if f.Category() == fault.PolicyViolation {
		telemetry.AuditPolicyBlock(ctx)
	}
}

func (s *runStep) failWithFault(ctx context.Context, f *fault.Fault, lastError string) error {
	id := faultTraceID(ctx)
	f = fault.ReportInvariant(ctx, f, id, telemetry.ReportPanic)
	e := f.Envelope(id)
	return s.commit(ctx, store.RunStep{Status: store.RunFailed, LastError: lastError}, []RuntimeEvent{{Type: "turn.failed", Code: e.Code, Fault: &e, Step: s.c.ModelStep}})
}

// Memoized inner calls are visited again when goja restarts. A checkpoint
// can be taken in the middle of that script, for example while awaiting an
// approval. Its cursor prevents replay of the prefix from counting twice.
func (r *codeReplay) recordOutcome(call providers.ToolCall, failed bool) error {
	if r.index <= r.step.c.InnerFailureCursor {
		return nil
	}
	r.step.c.InnerFailureCursor = r.index
	if r.step.c.ToolFailures.Record(call.Name, call.Arguments, failed) {
		return errToolRetryLimit
	}
	return nil
}

type invocationOutcome struct {
	call   providers.ToolCall
	failed bool
}

type toolObservationsKey struct{}
type toolObservations struct {
	events []invocationOutcome
	streak boundary.ToolFailureStreak
}
