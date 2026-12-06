package a2a

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/lamp-agent/lampos/gateway/interop"
)

type object = map[string]any

func agentCard(c interop.Caller) object {
	skills := make([]object, 0, len(c.Skills)+len(c.Policy.ExposedSkillsSummary))
	seen := map[string]bool{}
	for _, id := range c.Skills {
		if id != "" && !seen[id] {
			skills = append(skills, object{"id": id, "name": id})
			seen[id] = true
		}
	}
	// Creators can describe an exposed capability without publishing the
	// underlying mount. Reordering declarations must not rotate its card ID.
	for _, summary := range c.Policy.ExposedSkillsSummary {
		if summary == "" || seen[summary] {
			continue
		}
		digest := sha256.Sum256([]byte(summary))
		id := "summary:" + hex.EncodeToString(digest[:12])
		skills = append(skills, object{"id": id, "name": summary, "description": summary})
		seen[summary] = true
	}
	name := c.Name
	if name == "" {
		name = c.AgentID
	}
	return object{
		"name": name, "description": c.Description, "url": c.ServiceURL, "version": c.Version,
		"capabilities":       object{"streaming": true, "pushNotifications": c.PushEnabled, "stateTransitionHistory": true},
		"authentication":     object{"schemes": []string{"Bearer", "ApiKey"}},
		"defaultInputModes":  []string{"text/plain", "application/json"},
		"defaultOutputModes": []string{"text/plain", "application/json", "application/octet-stream"},
		"skills":             skills,
	}
}

func state(status string) string {
	switch status {
	case "QUEUED":
		return "submitted"
	case "RUNNING", "WAITING_SUBAGENTS", "WAITING_TIMER", "WAITING_REMOTE_JOB":
		return "working"
	case "WAITING_USER_INPUT", "WAITING_APPROVAL":
		return "input-required"
	case "COMPLETED", "COMPLETED_SUPPRESSED":
		return "completed"
	case "FAILED", "POISON_PILL", "QUARANTINED_POISON_PILL":
		return "failed"
	case "CANCELED":
		return "canceled"
	default:
		return "unknown"
	}
}

// input-required terminates this one streaming interaction. A follow-up send
// addresses the existing task and the exact challenge with a fresh RPC id.
func cycleDone(status string) bool {
	switch state(status) {
	case "working", "submitted":
		return false
	default:
		return true
	}
}

type part struct {
	Type     string                     `json:"type"`
	Text     string                     `json:"text,omitempty"`
	Data     json.RawMessage            `json:"data,omitempty"`
	File     *filePart                  `json:"file,omitempty"`
	Metadata map[string]json.RawMessage `json:"metadata,omitempty"`
}
type filePart struct {
	Name string `json:"name,omitempty"`
	MIME string `json:"mimeType"`
	URI  string `json:"uri"`
}
type message struct {
	Role     string                     `json:"role"`
	Parts    []part                     `json:"parts"`
	Metadata map[string]json.RawMessage `json:"metadata,omitempty"`
}
type status struct {
	State   string   `json:"state"`
	Message *message `json:"message,omitempty"`
}
type artifact struct {
	Name      string `json:"name,omitempty"`
	Index     int    `json:"index"`
	Parts     []part `json:"parts"`
	Append    bool   `json:"append"`
	LastChunk bool   `json:"lastChunk"`
}
type task struct {
	ID        string     `json:"id"`
	SessionID string     `json:"sessionId,omitempty"`
	Status    status     `json:"status"`
	Artifacts []artifact `json:"artifacts,omitempty"`
	History   []message  `json:"history,omitempty"`
}

func textMessage(role, text string) message {
	return message{Role: role, Parts: []part{{Type: "text", Text: text}}}
}

func taskStatus(t interop.Task) status {
	out := status{State: state(t.Status)}
	if out.State == "input-required" {
		var fields map[string]json.RawMessage
		if json.Unmarshal(t.Interaction, &fields) != nil || len(fields) == 0 {
			return out
		}
		// Only public challenge fields belong in the external protocol. Never
		// serialize an entire checkpoint or the run containing it.
		data := map[string]json.RawMessage{}
		for _, key := range []string{"interaction_id", "call_id", "kind", "tool_name", "allowed_decisions", "proposed_args", "risk_reason", "severity", "security_warning", "question", "options", "allow_multiple", "allow_freeform"} {
			if raw, ok := fields[key]; ok {
				data[key] = raw
			}
		}
		payload, _ := json.Marshal(data)
		out.Message = &message{Role: "agent", Parts: []part{{Type: "data", Data: payload}}}
	} else if t.Text != "" {
		msg := textMessage("agent", t.Text)
		out.Message = &msg
	}
	return out
}

func resourceAllowed(r interop.Resource, sid string) bool {
	if r.SessionID != "" && r.SessionID != sid {
		return false
	}
	u, err := url.Parse(r.URI)
	if err != nil || u.Scheme != "lamp" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || !strings.HasPrefix(u.Path, "/") {
		return false
	}
	segments := strings.Split(u.Path[1:], "/")
	for _, s := range segments {
		if s == "." || s == ".." || s == "" || strings.Contains(s, "\\") {
			return false
		}
	}
	return u.Host == "artifacts" && len(segments) == 1 ||
		u.Host == "sessions" && len(segments) == 3 && segments[0] == sid && segments[1] == "canvases"
}

func taskArtifacts(t interop.Task) []artifact {
	var out []artifact
	seen := map[string]bool{}
	for _, r := range t.Resources {
		if !resourceAllowed(r, t.SessionID) || seen[r.URI] {
			continue
		}
		seen[r.URI] = true
		mime := r.MIME
		if mime == "" {
			mime = "application/octet-stream"
		}
		f := &filePart{Name: r.Name, URI: r.URI, MIME: mime}
		out = append(out, artifact{Name: r.Name, Index: len(out), Parts: []part{{Type: "file", File: f}}, LastChunk: true})
	}
	if t.Text != "" && state(t.Status) == "completed" {
		out = append(out, artifact{Name: "response", Index: len(out), Parts: []part{{Type: "text", Text: t.Text}}, LastChunk: true})
	}
	return out
}

func presentTask(t interop.Task, history int) task {
	out := task{ID: t.ID, SessionID: t.SessionID, Status: taskStatus(t), Artifacts: taskArtifacts(t)}
	if history > 0 {
		for _, m := range t.History {
			switch m.Role {
			case "user":
				out.History = append(out.History, textMessage("user", m.Text))
			case "assistant", "agent":
				out.History = append(out.History, textMessage("agent", m.Text))
			}
		}
		if len(out.History) > history {
			out.History = out.History[len(out.History)-history:]
		}
	}
	return out
}
