package app

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app/stream"
)

type fields map[string]json.RawMessage

// A new upstream field must never silently become a consumer field. Nested
// structures are decoded explicitly so a receipt cannot hitchhike on metadata.
func scalarFields(src fields, names string) fields {
	out := fields{}
	for k := range strings.FieldsSeq(names) {
		v := bytes.TrimSpace(src[k])
		if len(v) != 0 && v[0] != '{' && v[0] != '[' && string(v) != "null" {
			out[k] = v
		}
	}
	return out
}

const (
	toolFields = "step event_id call_id tool_name"
	runFields  = "step event_id status checkpoint_step lease_epoch crash_takeover_count"
)

var eventFields = map[string]string{
	"agent.canvas.created":            "canvas_id current_revision kind updated_by",
	"agent.canvas.patched":            "canvas_id current_revision kind updated_by",
	"agent.canvas.user_updated":       "canvas_id current_revision kind updated_by",
	"agent.plan.updated":              "revision goal",
	"agent.swarm.updated":             "swarm_group_id join_policy quorum_count status timeout_at",
	"agent.preview.ready":             "preview_id port label visibility",
	"agent.workspace.checkpoint":      "checkpoint_id seq_no step_no target_kind files_changed_count lines_added lines_deleted",
	"agent.model.started":             "step",
	"agent.model.usage":               "step",
	"agent.run.started":               runFields,
	"agent.run.status":                runFields,
	"agent.run.resuming":              runFields,
	"agent.run.failed":                runFields + " code",
	"agent.run.quarantined":           runFields,
	"agent.run.canceled":              runFields,
	"agent.run.completed":             runFields + " personal_pulse",
	"agent.thinking.delta":            "step text",
	"agent.tool.proposed":             toolFields,
	"agent.tool.started":              toolFields,
	"agent.tool.completed":            toolFields,
	"agent.session.call_turn":         "event_id seq_no call_id turn_id role modality",
	"agent.steer.applied":             "id status event_seq",
	"agent.steer.expired":             "id text status event_seq",
	"agent.queue.updated":             "item_id status",
	"agent.interaction.ask_user":      "kind interaction_id call_id tool_name question allow_multiple allow_freeform",
	"agent.interaction.hitl_required": "kind interaction_id call_id tool_name risk_reason",
	"agent.interaction.resolved":      "interaction_id call_id tool_name decision decided_at",
}

func displayFields(typ string, src fields) fields {
	out := scalarFields(src, eventFields[typ])
	switch typ {
	case "agent.plan.updated", "agent.swarm.updated":
		key, columns := "items", "item_id position title status required assigned_agent_id acceptance_criteria outcome_note"
		if typ == "agent.swarm.updated" {
			key, columns = "members", "task_key target_agent_id child_run_id child_session_id status summary_text max_token_budget detail_artifact_uri"
		}
		var rows []fields
		if json.Unmarshal(src[key], &rows) == nil {
			for i := range rows {
				rows[i] = scalarFields(rows[i], columns)
				if uri := rows[i]["detail_artifact_uri"]; uri != nil {
					var ref string
					_ = json.Unmarshal(uri, &ref)
					if _, ok := api.ParseArtifactURI(ref); !ok {
						delete(rows[i], "detail_artifact_uri")
					}
				}
			}
			out[key], _ = json.Marshal(rows)
		}
	case "agent.model.usage":
		var usage fields
		if json.Unmarshal(src["usage"], &usage) == nil {
			out["usage"], _ = json.Marshal(scalarFields(usage, "InputTokens OutputTokens TotalTokens cached_prompt_tokens"))
		}
	case "agent.tool.completed":
		var result struct{ Status string }
		if json.Unmarshal(src["result"], &result) == nil {
			switch result.Status {
			case "REJECTED", "ANSWERED", "ERROR", "DEFERRED_FOR_SKILL_GUIDANCE":
				out["result"], _ = json.Marshal(map[string]string{"status": result.Status})
			}
		}
	case "agent.interaction.ask_user":
		var options []fields
		if json.Unmarshal(src["options"], &options) == nil {
			for i := range options {
				options[i] = scalarFields(options[i], "id label description")
			}
			out["options"], _ = json.Marshal(options)
		}
	case "agent.interaction.hitl_required":
		api.SetInteractionWarning(out)
		var decisions []string
		if json.Unmarshal(src["allowed_decisions"], &decisions) == nil {
			valid := make([]string, 0, len(decisions))
			for _, value := range decisions {
				switch value {
				case "APPROVE", "MODIFY_AND_APPROVE", "REJECT":
					valid = append(valid, value)
				}
			}
			out["allowed_decisions"], _ = json.Marshal(valid)
		}
	}
	return out
}

func displayHistory(row fields) fields {
	out := scalarFields(row, "id session_id source_session_id seq_no run_id subtype role modality")
	// A personal alert is plain text. No rich tags, remote media or
	// tool receipts are released via this projection.
	if string(row["personal_pulse"]) == "true" && string(row["role"]) == `"assistant"` && string(row["modality"]) == `"TEXT"` {
		out["personal_pulse"] = row["personal_pulse"]
		if text := scalarFields(row, "text")["text"]; text != nil {
			out["text"] = text
		}
		return out
	}
	if src := out["source_session_id"]; len(src) > 0 && !bytes.Equal(src, out["session_id"]) && string(row["role"]) == `"assistant"` && string(row["modality"]) == `"TEXT"` {
		var body string
		if json.Unmarshal(row["text"], &body) == nil {
			lexer := stream.NewLexer(string(out["id"]))
			var plain strings.Builder
			for _, token := range append(lexer.Feed([]byte(body)), lexer.Finish()...) {
				if token.Type == stream.TextDelta {
					plain.WriteString(token.Text)
				}
			}
			out["text"], _ = json.Marshal(plain.String())
		}
		return out
	}
	var call fields
	isCall := json.Unmarshal(row["call"], &call) == nil && call != nil
	if isCall {
		out["call"], _ = json.Marshal(scalarFields(call, "call_id turn_id ttfa_ms"))
	}
	role, modality := string(row["role"]), string(row["modality"])
	if modality == `"TOOL"` {
		// Only the receipt IDs and tool names feed the activity drawer. Arguments,
		// output parts and model text can contain credentials or capability URLs.
		var tool struct {
			ToolCallID string                      `json:",omitempty"`
			ToolCalls  []struct{ ID, Name string } `json:",omitempty"`
		}
		if json.Unmarshal(row["tool"], &tool) == nil && (tool.ToolCallID != "" || len(tool.ToolCalls) != 0) {
			out["tool"], _ = json.Marshal(tool)
		}
		return out
	}
	if role != `"user"` && !(isCall && role == `"assistant"`) {
		return out
	}
	if text := scalarFields(row, "text")["text"]; text != nil {
		out["text"] = text
	}
	var attachments []struct {
		URI  string `json:"uri"`
		MIME string `json:"mime"`
	}
	if json.Unmarshal(row["media"], &attachments) == nil {
		safe := attachments[:0]
		for _, item := range attachments {
			u, err := url.Parse(item.URI)
			if err == nil && (u.Scheme == "s3" || u.Scheme == "artifact") && u.User == nil && u.RawQuery == "" && u.Fragment == "" && u.Host != "" {
				safe = append(safe, item)
			}
		}
		if len(safe) != 0 {
			out["media"], _ = json.Marshal(safe)
		}
	}
	return out
}
