package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Correlation is local, authenticated metadata. Neither W3C baggage nor the
// incoming trace ID is a source of identity or a grant to enable debug capture.
type Correlation struct {
	AppID, UserID, AgentID, AgentName, SessionID, RunID, Topology string
	AgentVersion, StepNo                                          int
	Canary                                                        bool
}
type correlationKey struct{}

func WithCorrelation(ctx context.Context, c Correlation) context.Context {
	return context.WithValue(ctx, correlationKey{}, CorrelationFrom(ctx).merge(c))
}
func CorrelationFrom(ctx context.Context) Correlation {
	if ctx == nil {
		return Correlation{}
	}
	if c, ok := ctx.Value(correlationKey{}).(Correlation); ok {
		return c
	}
	return spanCorrelation(trace.SpanFromContext(ctx))
}

func (c Correlation) merge(n Correlation) Correlation {
	// A changed owner cannot inherit the previous owner's debug selector.
	if c.UserID != "" && n.UserID != "" && correlationID(c.UserID) != correlationID(n.UserID) {
		c = Correlation{}
	}
	if n.AgentID != "" && n.AgentID != c.AgentID {
		c.AgentID = n.AgentID
		c.AgentName = ""
		c.AgentVersion = 0
		c.Canary = false
	}
	if n.RunID != "" && n.RunID != c.RunID {
		c.RunID = n.RunID
		c.StepNo = 0
	}
	if n.AppID != "" {
		c.AppID = n.AppID
	}
	if n.UserID != "" {
		c.UserID = n.UserID
	}
	if n.AgentName != "" {
		c.AgentName = n.AgentName
	}
	if n.SessionID != "" {
		c.SessionID = n.SessionID
	}
	if n.Topology != "" {
		c.Topology = n.Topology
	}
	if n.AgentVersion > 0 {
		if c.AgentVersion != n.AgentVersion {
			c.Canary = n.Canary
		}
		c.AgentVersion = n.AgentVersion
	}
	if n.StepNo > 0 {
		c.StepNo = n.StepNo
	}
	if n.Canary {
		c.Canary = true
	}
	return c
}

var numericPII = regexp.MustCompile("^(?:[0-9]{10,15}|[1-9][0-9]{16}[0-9Xx]|[0-9]{3}-[0-9]{2}-[0-9]{4}|[0-9]{3}-[0-9]{3}-[0-9]{4})$")

func correlationID(id string) string {
	if id == "" || safeIdentifier(id) && !numericPII.MatchString(id) {
		return id
	}
	digest := sha256.Sum256([]byte(id))
	return "sha256:" + hex.EncodeToString(digest[:16])
}

func User(id string) attribute.KeyValue { return attribute.String("lamp.user_id", correlationID(id)) }
func Topology(value string) attribute.KeyValue {
	return attribute.String("lamp.topology", correlationID(value))
}
func Canary(value bool) attribute.KeyValue { return attribute.Bool("lamp.canary", value) }

// SDK Attributes can alias mutable span memory. Detached work and capture
// selectors read only the local snapshot, never a live parent's attributes.
func spanCorrelation(span trace.Span) Correlation {
	if s, ok := span.(*scopedSpan); ok {
		s.scope.mu.Lock()
		defer s.scope.mu.Unlock()
		return s.correlation
	}
	return Correlation{}
}

func correlationAttributes(attrs []attribute.KeyValue) Correlation {
	var c Correlation
	for _, a := range attrs {
		switch a.Key {
		case "lamp.app_id":
			c.AppID = a.Value.AsString()
		case "lamp.user_id":
			c.UserID = a.Value.AsString()
		case "lamp.agent_id":
			c.AgentID = a.Value.AsString()
		case "lamp.agent_version":
			c.AgentVersion = int(a.Value.AsInt64())
		case "gen_ai.agent.name":
			c.AgentName = a.Value.AsString()
		case "lamp.session_id":
			c.SessionID = a.Value.AsString()
		case "lamp.run_id":
			c.RunID = a.Value.AsString()
		case "lamp.step_no":
			c.StepNo = int(a.Value.AsInt64())
		case "lamp.topology":
			c.Topology = a.Value.AsString()
		case "lamp.canary":
			c.Canary = a.Value.AsBool()
		}
	}
	return c
}

// StampCorrelation enriches an existing span after resolving authenticated
// scope or the current blueprint. Use WithCorrelation for the returned scope.
func StampCorrelation(span trace.Span, c Correlation) {
	if p := active.Load(); p != nil && span != nil && span.IsRecording() {
		if s, ok := span.(*scopedSpan); ok {
			s.scope.mu.Lock()
			defer s.scope.mu.Unlock()
			c = s.correlation.merge(c)
			s.correlation = c
		}
		stamp(span, c, p.release)
	}
}

func stamp(span trace.Span, c Correlation, release string) {
	id := correlationID(c.AgentID)
	attrs := make([]attribute.KeyValue, 0, 18)
	tags := make([]string, 0, 3)
	if c.AppID != "" {
		app := correlationID(c.AppID)
		attrs = append(attrs, App(app))
		tags = append(tags, "app_id:"+app)
	}
	if c.UserID != "" {
		user := correlationID(c.UserID)
		attrs = append(attrs, User(user), attribute.String("langfuse.user.id", user))
	}
	if c.SessionID != "" {
		session := correlationID(c.SessionID)
		attrs = append(attrs, Session(session), attribute.String("gen_ai.conversation.id", session), attribute.String("langfuse.session.id", session))
	}
	if c.RunID != "" {
		attrs = append(attrs, Run(correlationID(c.RunID)))
	}
	if c.StepNo > 0 {
		attrs = append(attrs, Step(c.StepNo))
	}
	if c.Topology != "" {
		topology := correlationID(c.Topology)
		attrs = append(attrs, Topology(topology))
		tags = append(tags, "topology:"+topology)
	}
	if id != "" {
		name := c.AgentName
		if !safeIdentifier(name) || numericPII.MatchString(name) {
			name = id
		}
		attrs = append(attrs, Agent(id), attribute.String("gen_ai.agent.id", id), attribute.String("gen_ai.agent.name", name), attribute.String("langfuse.trace.name", "invoke_agent "+id), Canary(c.Canary))
		tags = append(tags, "canary:"+strconv.FormatBool(c.Canary))
		if c.AgentVersion > 0 {
			attrs = append(attrs, Version(c.AgentVersion), attribute.String("langfuse.version", id+"@v"+strconv.Itoa(c.AgentVersion)))
		}
	}
	if release != "" && c != (Correlation{}) {
		attrs = append(attrs, attribute.String("langfuse.release", release))
	}
	if len(tags) > 0 {
		attrs = append(attrs, attribute.StringSlice("langfuse.trace.tags", tags))
	}
	span.SetAttributes(attrs...)
}

// AttributePropagatingProcessor runs before any exporter, including the
// in-memory recorder. Per-call context keeps parallel sibling scopes isolated.
type AttributePropagatingProcessor struct{ Release string }

func (p AttributePropagatingProcessor) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	attrs := span.Attributes()
	c := CorrelationFrom(ctx).merge(correlationAttributes(attrs))
	stamp(span, c, p.Release)
	op := span.Name()
	for _, a := range attrs {
		if a.Key == "gen_ai.operation.name" {
			op = a.Value.AsString()
		}
	}
	kind := "span"
	switch op {
	case "invoke_agent":
		kind = "agent"
	case "chat", "generate_media", "generate_content", "text_completion":
		kind = "generation"
	case "embeddings", "embedding":
		kind = "embedding"
	case "execute_tool":
		kind = "tool"
	case "retriever", "retrieve":
		kind = "retriever"
	case "lamp.eval.trial":
		kind = "evaluator"
	case "plan":
	default:
		if strings.HasPrefix(op, "invoke_agent ") {
			op = "invoke_agent"
			kind = "agent"
		} else if c.AgentID != "" {
			op = "invoke_agent"
		} else {
			return
		}
	}
	span.SetAttributes(Operation(op), attribute.String("langfuse.observation.type", kind))
}

func (AttributePropagatingProcessor) OnEnd(sdktrace.ReadOnlySpan)      {}
func (AttributePropagatingProcessor) Shutdown(context.Context) error   { return nil }
func (AttributePropagatingProcessor) ForceFlush(context.Context) error { return nil }
