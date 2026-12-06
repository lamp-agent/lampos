package telemetry

import (
	"github.com/lamp-agent/lampos/api"
	"go.opentelemetry.io/otel/trace"
)

// NameAgentInvocation adds the authorized registry ID only after Start has
// established the invocation's independent information-flow scope. A missing,
// malformed or credential-like ID leaves the static operation name intact.
func NameAgentInvocation(span trace.Span, agentID string) {
	if span != nil && span.IsRecording() && api.ValidAgentID(agentID) && safeIdentifier(agentID) {
		span.SetName("invoke_agent " + agentID)
	}
}
