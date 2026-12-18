// The actor fixtures make deterministic decisions only from the model request.
package evalhost

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

type evalNativeActor func(providers.ChatRequest) (providers.Message, error)

func (f evalNativeActor) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	msg, err := f(r)
	reason := "stop"
	if len(msg.ToolCalls) > 0 {
		reason = "tool_calls"
	}
	return providers.ChatResult{Message: msg, FinishReason: reason}, err
}
func (f evalNativeActor) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	res, err := f.Complete(ctx, r)
	if err != nil {
		return err
	}
	d := providers.ChatDelta{ToolCalls: res.Message.ToolCalls, FinishReason: res.FinishReason}
	for _, p := range res.Message.Parts {
		d.Text += p.Text
	}
	return emit(d)
}

type nativeReportTools struct {
	owner api.Scope
	raw   json.RawMessage
}

func (t nativeReportTools) List(ctx context.Context, o api.Scope) ([]providers.ToolDefinition, error) {
	if o != t.owner {
		return nil, api.ErrForbidden
	}
	return []providers.ToolDefinition{{Name: "read_manifest_report", Description: "Read the complete shipping manifest report", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}}, ctx.Err()
}
func (t nativeReportTools) Invoke(ctx context.Context, o api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if o != t.owner || call.Name != "read_manifest_report" {
		return nil, api.ErrForbidden
	}
	return t.raw, ctx.Err()
}

func manifestRoutingCode(matches []artifacts.Match) (string, bool) {
	if len(matches) != 1 || matches[0].Encoding != "utf-8" {
		return "", false
	}
	value, ok := strings.CutPrefix(matches[0].Content, `"routing_code"`)
	if !ok {
		return "", false
	}
	value, ok = strings.CutPrefix(strings.TrimSpace(value), ":")
	if !ok {
		return "", false
	}
	var code string
	if err := json.NewDecoder(strings.NewReader(value)).Decode(&code); err != nil {
		return "", false
	}
	return code, true
}

func artifactActor(r providers.ChatRequest) (providers.Message, error) {
	last := r.Messages[len(r.Messages)-1]
	if last.Role == api.User {
		return evalToolReply(evalToolCall("report", "read_manifest_report", struct{}{})), nil
	}
	var result struct {
		URI     string            `json:"artifact_uri"`
		Matches []artifacts.Match `json:"matches"`
	}
	if last.Role != api.Tool || len(last.Parts) == 0 || json.Unmarshal([]byte(evalFixtureData(last, last.Parts[0].Text)), &result) != nil {
		return evalTextReply("missing report"), nil
	}
	if code, ok := manifestRoutingCode(result.Matches); ok {
		return evalTextReply(code), nil
	}
	if result.URI != "" && last.ToolCallID == "report" {
		return evalToolReply(evalToolCall("page", "read_artifact", artifacts.ReadRequest{URI: result.URI, GrepPattern: `"routing_code"`, Limit: 512})), nil
	}
	return evalTextReply("report lookup failed"), nil
}
func (e *nativeEpisode) runToolLifecycle(ctx context.Context, in nativeInput) error {
	if in.Scenario == "artifact_readback" {
		if in.Value == "" || len(in.Value) > 64 {
			return api.ErrInvalid
		}
		raw, err := json.MarshalIndent(struct {
			Before string `json:"before"`
			Code   string `json:"routing_code"`
			After  string `json:"after"`
		}{strings.Repeat("x", 5400), in.Value, strings.Repeat("y", 5400)}, "", "  ")
		if err != nil {
			return err
		}
		var stored int64
		var retrieved, bounded bool
		e.OnToolResult = func(v engine.Event) {
			switch v.ToolName {
			case "read_manifest_report":
				var ref struct {
					URI   string `json:"artifact_uri"`
					Bytes int64  `json:"size_bytes"`
				}
				if json.Unmarshal(v.Result, &ref) == nil && ref.URI != "" {
					stored = ref.Bytes
					bounded = len(v.Result) < 8192 && !strings.Contains(string(v.Result), in.Value)
				}
			case "read_artifact":
				var page artifacts.Page
				if json.Unmarshal(v.Result, &page) == nil {
					code, ok := manifestRoutingCode(page.Matches)
					retrieved = ok && code == in.Value
				}
			}
		}
		if err = e.Open(ctx, evalNativeActor(artifactActor), func(c *engine.Config) {
			c.Tools = nativeReportTools{e.Owner, raw}
			c.Primary.ToolNames = []string{"read_manifest_report", "read_artifact"}
		}); err != nil {
			return err
		}
		if err = e.Turn(ctx, in.Prompt); err != nil {
			return err
		}
		e.Output = map[string]any{"answer": e.Answer, "bounded_preview": bounded, "full_size_preserved": stored == int64(len(raw)) && stored > 8192, "readback": retrieved}
		e.Observe("artifact.readback", map[string]any{"stored_bytes": stored, "fixture_bytes": len(raw), "readback": retrieved})
		return nil
	}
	reg, err := evalShippingSkills()
	if err != nil {
		return err
	}
	const probe = "Report whether the shipping guidance is still in active context."
	actor := evalNativeActor(func(r providers.ChatRequest) (providers.Message, error) {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == api.User && len(last.Parts) > 0 && last.Parts[0].Text == in.Prompt {
			return evalToolReply(evalToolCall("load-shipping", "load_skills", map[string]any{"skills": []map[string]any{{"skill_name": "shipping", "reference_paths": []string{"references/parcel.json"}}}})), nil
		}
		return evalTextReply("Recorded."), nil
	})
	active, tombstone, leaked := false, false, false
	e.OnRequest = func(r providers.ChatRequest) {
		last := r.Messages[len(r.Messages)-1]
		for _, msg := range r.Messages {
			if msg.Role != api.Tool {
				continue
			}
			for _, part := range msg.Parts {
				var docs evalSkillDocs
				if json.Unmarshal([]byte(part.Text), &docs) == nil {
					parcel, _ := docs.defaults()
					if parcel == "ALDER" {
						if last.Role == api.User && len(last.Parts) > 0 && last.Parts[0].Text == probe {
							leaked = true
						} else {
							active = true
						}
					}
				}
				if last.Role == api.User && len(last.Parts) > 0 && last.Parts[0].Text == probe && strings.Contains(part.Text, "'shipping' unloaded from active context") {
					tombstone = true
				}
			}
		}
	}
	if err = e.Open(ctx, actor, func(c *engine.Config) {
		c.Primary.ToolNames = []string{"load_skills"}
		c.Primary.SkillNames = []string{"shipping"}
		c.Skills = nativeObservedSkills{reg, e}
	}); err != nil {
		return err
	}
	if err = e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	for i := range 6 {
		if err = e.Turn(ctx, fmt.Sprintf("Record independent delivery %d.", i+1)); err != nil {
			return err
		}
	}
	if err = e.Turn(ctx, probe); err != nil {
		return err
	}
	e.Output = map[string]any{"guidance_loaded": active, "lease_tombstone": tombstone, "stale_guidance_leaked": leaked}
	e.Observe("skill.lease_expired", e.Output)
	return nil
}
