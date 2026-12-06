package telemetry

import (
	"context"
	"io"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api/redaction"
	"go.opentelemetry.io/otel/trace"
)

// InstallLogging is called once by a command, before constructing its services.
// Protocol output (stdio, address discovery and CLI reports) stays on stdout.
func InstallLogging() {
	slog.SetDefault(slog.New(NewLogHandler(os.Stderr, nil)))
}

// NewLogHandler keeps correlation at the root even under WithGroup. Bound
// attributes are sanitized once. All derived loggers share the JSON writer lock.
func NewLogHandler(w io.Writer, options *slog.HandlerOptions) slog.Handler {
	return &logHandler{out: slog.NewJSONHandler(w, options)}
}

type logHandler struct {
	out slog.Handler
	// Each frame holds the attributes bound before the next WithGroup.
	frames []logFrame
}

type logFrame struct {
	name     string
	attrs    []slog.Attr
	suppress bool
}

func (h *logHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return !privateTelemetry(ctx) && h.out.Enabled(ctx, l)
}

func (h logHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return &h
	}
	h.frames = append(slices.Clip(h.frames), logFrame{name: name, suppress: !validLogKey(name) || sensitiveLogKey.MatchString(name)})
	return &h
}

func (h logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.frames = slices.Clone(h.frames)
	if len(h.frames) == 0 {
		h.frames = append(h.frames, logFrame{})
	}
	f := &h.frames[len(h.frames)-1]
	f.attrs = slices.Clip(f.attrs)
	for _, a := range attrs {
		if v, ok := logAttr(a); ok {
			f.attrs = append(f.attrs, v)
		}
	}
	return &h
}

var sensitiveLogKey = regexp.MustCompile("(?i)authorization|cookie|key_material|api[_-]?key|app[_-]?key|private|passport|secret|token|password|passwd|credential|prompt|body|payload|url|media|arguments|headers|^err(or)?$|(?:^|[._-])(?:raw|args|content|inputs?|outputs?|messages?|images?|audio|video|transcript|text|response)(?:$|[._-])")

func logText(s string) string {
	if len(s) > 1024 || strings.Contains(s, "://") || credential.MatchString(s) {
		return "[redacted]"
	}
	// Normal operation messages are static words. Keep the hot path away
	// from the full set of free-text redaction expressions.
	simple := true
	for _, c := range s {
		if c != ' ' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			simple = false
			break
		}
	}
	if simple && !strings.Contains(strings.ToLower(s), "bearer ") && !strings.Contains(strings.ToLower(s), "basic ") {
		return s
	}
	return redaction.RedactSecretsAndPII(secretLine.ReplaceAllLiteralString(s, "[redacted]"))
}

func validLogKey(k string) bool {
	// Do not let fields supplied by a logger impersonate request metadata.
	switch k {
	case "trace_id", "span_id", "run_id", "session_id", "agent_id", "agent_version", "app_id", "user_id", "step_no", "msg", "time", "level":
		return false
	}
	return k == "" || safeIdentifier(k)
}

func logAttr(a slog.Attr) (slog.Attr, bool) {
	if !validLogKey(a.Key) {
		return slog.Attr{}, false
	}
	if sensitiveLogKey.MatchString(a.Key) {
		return slog.String(a.Key, "[redacted]"), true
	}
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindString:
		if numericPII.MatchString(v.String()) {
			v = slog.StringValue("[redacted]")
		} else if !safeIdentifier(v.String()) {
			v = slog.StringValue(logText(v.String()))
		}
	case slog.KindAny:
		// Unknown marshalers, wrapped errors and byte slices can carry raw data.
		return slog.String(a.Key, "[redacted]"), true
	case slog.KindGroup:
		attrs := make([]slog.Attr, 0, len(v.Group()))
		for _, inner := range v.Group() {
			if child, ok := logAttr(inner); ok {
				attrs = append(attrs, child)
			}
		}
		v = slog.GroupValue(attrs...)
	}
	return slog.Attr{Key: a.Key, Value: v}, true
}

func (h *logHandler) Handle(ctx context.Context, r slog.Record) error {
	if privateTelemetry(ctx) {
		return nil
	}
	out := slog.NewRecord(r.Time, r.Level, logText(r.Message), r.PC)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		out.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	} else if id, ok := ctx.Value(incidentKey{}).(string); ok {
		out.AddAttrs(slog.String("trace_id", id))
	}
	c := CorrelationFrom(ctx)
	id := func(k, v string) {
		if v != "" {
			out.AddAttrs(slog.String(k, correlationID(v)))
		}
	}
	id("app_id", c.AppID)
	id("user_id", c.UserID)
	id("agent_id", c.AgentID)
	if c.AgentVersion > 0 {
		out.AddAttrs(slog.Int("agent_version", c.AgentVersion))
	}
	id("session_id", c.SessionID)
	id("run_id", c.RunID)
	if c.StepNo > 0 {
		out.AddAttrs(slog.Int("step_no", c.StepNo))
	}
	var attrs []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		if a, ok := logAttr(a); ok {
			attrs = append(attrs, a)
		}
		return true
	})
	for i := len(h.frames) - 1; i >= 0; i-- {
		f := h.frames[i]
		if f.suppress {
			attrs = nil
			continue
		}
		attrs = append(slices.Clip(f.attrs), attrs...)
		if f.name != "" {
			attrs = []slog.Attr{{Key: f.name, Value: slog.GroupValue(attrs...)}}
		}
	}
	out.AddAttrs(attrs...)
	return h.out.Handle(ctx, out)
}
