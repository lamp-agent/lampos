package model

import (
	"context"

	"go.opentelemetry.io/otel/trace"
)

type providerScope struct{ context.Context }

func (providerScope) Value(any) any { return nil }

// PluginContext keeps deadlines and W3C ancestry while excluding the host's
// live span and request-local handles (passports, quota and execution state).
func PluginContext(ctx context.Context) context.Context {
	return trace.ContextWithSpanContext(providerScope{ctx}, trace.SpanContextFromContext(ctx))
}
