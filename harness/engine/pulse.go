package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const suppressProactive = "suppress_proactive_output"

func (s *runStep) proactive() bool {
	return s.run.Origin == store.OriginProactiveCron || s.run.Origin == store.OriginProactiveEventBatch
}

func (c *runCheckpoint) started() bool { return c.PulseStarted || c.OriginSeq != 0 }

func proactiveDefinitions(defs []providers.ToolDefinition) []providers.ToolDefinition {
	// These operations require a committed initiating message. The scheduler
	// cannot manufacture one or select an unrelated speaker from this room.
	defs = slices.DeleteFunc(slices.Clone(defs), func(d providers.ToolDefinition) bool {
		return d.Name == "spawn_subagent" || d.Name == "save_memory" || d.Name == suppressProactive
	})
	return append(defs, providers.ToolDefinition{Name: suppressProactive, Description: "This is a proactive background check. Call this tool if there is nothing actionable to send. Otherwise return the final message for the user. Suppression discards the entire proposed tool batch.", Parameters: json.RawMessage(`{"type":"object","required":["reason"],"properties":{"reason":{"type":"string","minLength":1,"maxLength":512}},"additionalProperties":false}`)})
}

// Build the private model turn from the pinned public prefix and this run's
// committed tool checkpoints. The trigger envelope and feed stay at user authority.
func (s *runStep) pulseWindow(w harness.Window) (harness.Window, error) {
	body, err := json.Marshal(struct {
		Origin      string          `json:"scheduled_origin"`
		Instruction string          `json:"instruction"`
		Events      json.RawMessage `json:"external_events,omitempty"`
	}{s.run.Origin, s.in.Text, s.in.Events})
	if err != nil {
		return w, err
	}
	event := harness.SessionEvent{Role: api.User, Modality: api.Text, Text: string(body), Tool: json.RawMessage(`{"lamp_scheduled":true}`)}
	if s.run.Origin == store.OriginProactiveEventBatch || len(s.in.Events) != 0 {
		event.Tool = json.RawMessage(`{"lamp_untrusted_source":"external_events"}`)
	}
	w.Events = append(slices.Clone(w.Events), event)
	w.Events = append(w.Events, s.c.PrivateEvents...)
	return w, nil
}

func (s *runStep) suppressPulse(ctx context.Context, reply providers.Message, usage providers.Usage) (bool, error) {
	for _, call := range reply.ToolCalls {
		if call.Name != suppressProactive {
			continue
		}
		var args struct {
			Reason string `json:"reason"`
		}
		if parseArgs(call.Arguments, &args) != nil || strings.TrimSpace(args.Reason) == "" || len([]rune(args.Reason)) > 512 {
			continue // The normal durable tool batch returns an argument error.
		}
		// No external action takes place. Its receipt is the fenced terminal
		// commit. A retry of the same tool call reserves quota only once.
		if err := chargeTool(ctx, api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, call.ID)); err != nil {
			return true, err
		}
		s.c.PrivateEvents = nil
		return true, s.commit(ctx, store.RunStep{Status: store.RunCompletedSuppressed, PrivateCachedPromptTokens: uint64(usage.CachedPromptTokens)}, nil)
	}
	return false, nil
}
