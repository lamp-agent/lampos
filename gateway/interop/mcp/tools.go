package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/gateway/interop"
)

func tools(c interop.Caller) []object {
	tool := func(name, description string, props object, required ...string) object {
		return object{"name": name, "description": description, "inputSchema": object{"type": "object", "properties": props, "required": required, "additionalProperties": false}}
	}
	strType := func(max int) object { return object{"type": "string", "minLength": 1, "maxLength": max} }
	task := object{"task_id": strType(256)}
	prompt := object{"prompt": strType(65536), "session_id": strType(256)}
	decisions := []string{"RESPOND", "REJECT"}
	reply := object{
		"task_id": strType(256), "interaction_id": strType(256), "call_id": strType(4096),
		"option_ids": object{"type": "array", "items": strType(256), "uniqueItems": true, "maxItems": 64},
		"freeform":   strType(8192), "feedback": strType(4096),
	}
	if c.QuotaExhausted {
		decisions = []string{"REJECT"}
		delete(reply, "option_ids")
		delete(reply, "freeform")
	} else if c.Policy.ExternalCallerTrustLevel == policy.TrustedDelegate {
		decisions = append(decisions, "APPROVE", "MODIFY_AND_APPROVE")
		reply["modified_args"] = object{"type": "object"}
	}
	reply["decision"] = object{"type": "string", "enum": decisions}
	var list []object
	if !c.QuotaExhausted {
		list = append(list, tool("ask_agent", "Ask this agent and wait for a result or an interaction. Supply session_id to continue a conversation.", prompt, "prompt"),
			tool("start_background_task", "Start a durable task and return immediately with its task_id.", prompt, "prompt"))
	}
	description := "Answer a pending question with RESPOND, or provide a permitted approval decision for the specified call."
	if c.QuotaExhausted {
		description = "Reject a pending approval for the specified call."
	}
	return append(list,
		tool("poll_task_status", "Read the current state, any pending interaction and available resources.", task, "task_id"),
		tool("cancel_task", "Request cancellation of a durable task.", task, "task_id"),
		tool("respond_to_interaction", description, reply, "task_id", "interaction_id", "call_id", "decision"))
}

func nonempty(s string, n int) bool {
	return len(s) <= n && strings.TrimSpace(s) != "" && !strings.ContainsRune(s, 0)
}

func decodeCall(p fields) (interop.Request, *fault) {
	var q interop.Request
	args, ok := asObject(p["arguments"])
	if !ok || !only(p, "name", "arguments", "_meta") {
		return q, invalidParams
	}
	name := str(p["name"])
	switch name {
	case "ask_agent", "start_background_task":
		q.Action = interop.Submit
		q.Text = str(args["prompt"])
		q.SessionID = str(args["session_id"])
		if !only(args, "prompt", "session_id") || !nonempty(q.Text, 65536) || args["session_id"] != nil && !opaqueID.MatchString(q.SessionID) {
			return q, invalidParams
		}
	case "poll_task_status", "cancel_task", "respond_to_interaction":
		q.TaskID = str(args["task_id"])
		if !opaqueID.MatchString(q.TaskID) {
			return q, invalidParams
		}
		if name == "respond_to_interaction" {
			q.Action = interop.Respond
			d, ok := decision(args)
			if !ok {
				return q, invalidParams
			}
			q.Decision = d
		} else {
			if !only(args, "task_id") {
				return q, invalidParams
			}
			q.Action = interop.Get
			if name == "cancel_task" {
				q.Action = interop.Cancel
			}
		}
	default:
		return q, invalidParams
	}
	return q, nil
}

func decision(a fields) (interop.Decision, bool) {
	d := interop.Decision{InteractionID: str(a["interaction_id"]), CallID: str(a["call_id"]), Decision: str(a["decision"])}
	if !opaqueID.MatchString(d.InteractionID) || !nonempty(d.CallID, 4096) {
		return d, false
	}
	keys := []string{"task_id", "interaction_id", "call_id", "decision"}
	switch d.Decision {
	case "RESPOND":
		keys = append(keys, "option_ids", "freeform")
		if v, ok := a["option_ids"]; ok {
			if json.Unmarshal(v, &d.Selected) != nil || d.Selected == nil || len(d.Selected) > 64 {
				return d, false
			}
			seen := map[string]bool{}
			for _, id := range d.Selected {
				if !nonempty(id, 256) || seen[id] {
					return d, false
				}
				seen[id] = true
			}
		}
		if v, ok := a["freeform"]; ok {
			d.Freeform = str(v)
			if !nonempty(d.Freeform, 8192) {
				return d, false
			}
		}
		if len(d.Selected) == 0 && d.Freeform == "" {
			return d, false
		}
	case "REJECT":
		keys = append(keys, "feedback")
		if v, ok := a["feedback"]; ok {
			d.Feedback = str(v)
			if !nonempty(d.Feedback, 4096) {
				return d, false
			}
		}
	case "APPROVE":
	case "MODIFY_AND_APPROVE":
		keys = append(keys, "modified_args")
		d.ModifiedArgs = a["modified_args"]
		if _, ok := asObject(d.ModifiedArgs); !ok || len(d.ModifiedArgs) > 256<<10 {
			return d, false
		}
	default:
		return d, false
	}
	return d, only(a, keys...)
}

func failedStatus(status string) bool {
	switch status {
	case "FAILED", "POISON_PILL", "QUARANTINED_POISON_PILL":
		return true
	}
	return false
}

func pending(status string) bool {
	switch status {
	case "QUEUED", "RUNNING", "WAITING_REMOTE_JOB", "WAITING_SUBAGENTS", "WAITING_TIMER":
		return true
	}
	return false
}

func toolFailure(err error) (any, *fault) {
	text := "Agent request could not be completed."
	switch {
	case errors.Is(err, api.ErrForbidden):
		text = "Task or action unavailable."
	case errors.Is(err, api.ErrInvalid):
		text = "Invalid task arguments."
	case errors.Is(err, api.ErrConflict):
		text = "Task state changed. Poll the task before continuing."
	case errors.Is(err, api.ErrQuotaExceeded):
		text = "Agent quota exceeded."
	}
	return object{"isError": true, "content": []object{textContent(text)}}, nil
}

// The POST owns the progress stream, never the durable job. Dropping the
// connection or cancelling the wait doesn't resubmit or cancel the task.
func (s *Server) call(ctx context.Context, c interop.Caller, q interop.Request, name string, stream *sseWriter, token json.RawMessage) (any, *fault) {
	if q.Action == interop.Respond && c.Policy.ExternalCallerTrustLevel != policy.TrustedDelegate && q.Decision.Decision != "RESPOND" && q.Decision.Decision != "REJECT" {
		return toolFailure(api.ErrForbidden)
	}
	out, err := s.backend.Execute(ctx, c, q)
	if err != nil {
		return toolFailure(err)
	}
	task := out.Task
	if task.ID == "" || q.TaskID != "" && task.ID != q.TaskID || q.SessionID != "" && task.SessionID != q.SessionID {
		return nil, internalError
	}
	if name != "ask_agent" {
		return taskResult(task)
	}

	count := uint64(0)
	lastWrite := time.Now()
	progress := func(text string) bool {
		if stream == nil {
			return true
		}
		count++
		lastWrite = time.Now()
		return stream.send(object{"jsonrpc": "2.0", "method": "notifications/progress", "params": object{
			"progressToken": token, "progress": count, "message": text, "_meta": object{"io.lamp/taskId": task.ID},
		}})
	}
	if !progress(task.Status) {
		return nil, internalError
	}
	if !pending(task.Status) {
		return taskResult(task)
	}
	poll := interop.Request{Action: interop.Events, TaskID: task.ID}
	for ctx.Err() == nil {
		next, err := s.backend.Execute(ctx, c, poll)
		if err != nil {
			return toolFailure(err)
		}
		if next.Task.ID != task.ID || next.Task.SessionID != task.SessionID || task.RunID != "" && next.Task.RunID != task.RunID {
			return nil, internalError
		}
		previous := poll.After
		for _, event := range next.Events {
			if event.Seq <= poll.After {
				return nil, internalError
			}
			poll.After = event.Seq
			message := event.Text
			if message == "" {
				message = event.Type
			}
			if message == "" {
				message = event.Status
			}
			if message != "" && !progress(message) {
				return nil, internalError
			}
		}
		if next.More {
			if poll.After == previous {
				return nil, internalError
			}
			continue
		}
		if !pending(next.Task.Status) {
			if _, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Check}); err != nil {
				return toolFailure(err)
			}
			return taskResult(next.Task)
		}
		if next.Task.Status != task.Status {
			if !progress(next.Task.Status) {
				return nil, internalError
			}
		} else if stream != nil && time.Since(lastWrite) >= 10*time.Second {
			if !progress(next.Task.Status) {
				return nil, internalError
			}
			lastWrite = time.Now()
		}
		task = next.Task
		select {
		case <-ctx.Done():
			return nil, internalError
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil, internalError
}
