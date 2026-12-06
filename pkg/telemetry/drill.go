package telemetry

import (
	"context"

	"github.com/lamp-agent/lampos/api/traffic"
	"go.opentelemetry.io/otel/trace"
)

type drillIngressKey struct{}

// IsolateDrillIngress removes inherited trace and baggage before the isolated
// gateway verifies a drill. This marker controls telemetry only. It grants no
// identity, storage access, or permission to inject faults.
func IsolateDrillIngress(ctx context.Context) context.Context {
	return context.WithValue(detachTrace(ctx), drillIngressKey{}, true)
}

func detachTrace(ctx context.Context) context.Context {
	return trace.ContextWithSpan(WithoutBaggage(ctx), disabledSpan)
}

func privateTelemetry(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
		return true
	}
	marked, _ := ctx.Value(drillIngressKey{}).(bool)
	return marked
}
