package telemetry

import (
	"context"
	"log/slog"
	"runtime"
	"strconv"

	"go.opentelemetry.io/otel/trace"
)

// TraceID returns the active diagnostic trace. Requests without telemetry use
// the HTTP fault boundary's generated ID.
func TraceID(ctx context.Context) string {
	if privateTelemetry(ctx) {
		return ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

type incidentKey struct{}

// ReportPanic records the complete symbolized call chain. Capturing only
// symbols and source lines keeps arguments, locals and panic values private.
func ReportPanic(ctx context.Context, id string, stack []runtime.Frame) {
	if privateTelemetry(ctx) {
		return
	}
	fields := make([]slog.Attr, 0, len(stack))
	for i, frame := range stack {
		fields = append(fields, slog.Group("frame_"+strconv.Itoa(i),
			slog.String("function", frame.Function), slog.String("file", frame.File), slog.Int("line", frame.Line)))
	}
	ctx = context.WithValue(ctx, incidentKey{}, id)
	slog.LogAttrs(ctx, slog.LevelError, "isolated internal failure", slog.String("trace_id", id), slog.Attr{Key: "stack", Value: slog.GroupValue(fields...)})
}
