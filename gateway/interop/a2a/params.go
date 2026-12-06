package a2a

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type parameters struct {
	ID            string                     `json:"id"`
	SessionID     string                     `json:"sessionId,omitempty"`
	HistoryLength *int                       `json:"historyLength,omitempty"`
	Message       *message                   `json:"message,omitempty"`
	Push          json.RawMessage            `json:"pushNotification,omitempty"`
	PushConfig    json.RawMessage            `json:"pushNotificationConfig,omitempty"`
	After         *uint64                    `json:"after_seq,omitempty"`
	Metadata      map[string]json.RawMessage `json:"metadata,omitempty"`
}

// Keep the opaque task ID independent of the JSON-RPC correlation ID. The
// backend scopes the former by caller, application, Agent and protocol.
func translate(r *http.Request, q request, c interop.Caller) (interop.Request, *rpcError) {
	var p parameters
	var req interop.Request
	switch q.Method {
	case "tasks/send", "tasks/sendSubscribe", "tasks/get", "tasks/resubscribe", "tasks/cancel", "tasks/pushNotification/set", "tasks/pushNotification/get":
	default:
		return req, noMethod
	}
	if !decode(q.Params, &p) || !api.ValidExternalID(p.ID) || p.SessionID != "" && !api.ValidExternalID(p.SessionID) {
		return req, badParams
	}
	req.TaskID = p.ID
	isSend := q.Method == "tasks/send" || q.Method == "tasks/sendSubscribe"
	if !isSend && (p.Message != nil || p.SessionID != "" || p.Push != nil) || q.Method != "tasks/pushNotification/set" && p.PushConfig != nil {
		return req, badParams
	}
	if isSend || q.Method == "tasks/get" || q.Method == "tasks/resubscribe" {
		req.HistoryLength = 100
		if p.HistoryLength != nil {
			if *p.HistoryLength < 0 || *p.HistoryLength > 100 {
				return req, badParams
			}
			req.HistoryLength = *p.HistoryLength
		}
	} else if p.HistoryLength != nil {
		return req, badParams
	}
	if q.Method == "tasks/resubscribe" {
		cursor, valid := resumeCursor(p, r)
		if !valid {
			return req, badParams
		}
		req.After = cursor
	} else if p.After != nil {
		return req, badParams
	}
	if q.Method == "tasks/sendSubscribe" || q.Method == "tasks/resubscribe" {
		req.HistoryLength = 0 // Incremental events never carry a copy of history.
	}
	switch q.Method {
	case "tasks/send", "tasks/sendSubscribe":
		if p.Push != nil && string(p.Push) != "null" {
			if !c.PushEnabled {
				return req, noPush
			}
			return req, &rpcError{-32004, "Register callbacks with tasks/pushNotification/set"}
		}
		req.SessionID = p.SessionID
		if failure := sendMessage(&req, p); failure != nil {
			return req, failure
		}
	case "tasks/get", "tasks/resubscribe":
		req.Action = interop.Get
	case "tasks/cancel":
		req.Action = interop.Cancel
	case "tasks/pushNotification/set", "tasks/pushNotification/get":
		if !c.PushEnabled {
			return req, noPush
		}
		req.Action = interop.PushGet
		if q.Method == "tasks/pushNotification/set" {
			req.Action = interop.PushSet
			if p.PushConfig == nil {
				return req, badParams
			}
			if string(p.PushConfig) != "null" {
				var cfg interop.PushConfig
				if !decode(p.PushConfig, &cfg) || !validIdentifier(cfg.URL, 4096) || len(cfg.Token) < 32 || len(cfg.Token) > 256 ||
					strings.IndexFunc(cfg.Token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
					return req, badParams
				}
				req.Push = &cfg
			}
		}
	}
	return req, nil
}

func resumeCursor(p parameters, r *http.Request) (uint64, bool) {
	var seq uint64
	seen := false
	add := func(value string) bool {
		n, err := strconv.ParseUint(value, 10, 63)
		if err != nil || seen && n != seq {
			return false
		}
		seq, seen = n, true
		return true
	}
	if p.After != nil && !add(strconv.FormatUint(*p.After, 10)) {
		return 0, false
	}
	if raw, ok := p.Metadata["after_seq"]; ok && !add(string(raw)) {
		return 0, false
	}
	for _, value := range r.Header.Values("Last-Event-ID") {
		if !add(value) {
			return 0, false
		}
	}
	for _, value := range r.URL.Query()["after_seq"] {
		if !add(value) {
			return 0, false
		}
	}
	return seq, true
}

func sendMessage(req *interop.Request, p parameters) *rpcError {
	m := p.Message
	if m == nil || m.Role != "user" || len(m.Parts) == 0 || len(m.Parts) > 64 {
		return badParams
	}
	var texts []string
	var d interop.Decision
	hasData := false
	for _, v := range m.Parts {
		switch v.Type {
		case "text":
			if v.File != nil || v.Data != nil || strings.TrimSpace(v.Text) == "" || strings.ContainsRune(v.Text, 0) {
				return badParams
			}
			texts = append(texts, v.Text)
		case "data":
			if hasData || v.Text != "" || v.File != nil || len(v.Data) == 0 || v.Data[0] != '{' || !decode(v.Data, &d) {
				return badParams
			}
			hasData = true
		default:
			return badContent
		}
	}
	text := strings.Join(texts, "\n")
	// A bare text send is a submission (or its retry), never approval or an
	// answer inferred from whatever challenge happens to be outstanding.
	for _, metadata := range []map[string]json.RawMessage{p.Metadata, m.Metadata} {
		for key, dst := range map[string]*string{"interaction_id": &d.InteractionID, "call_id": &d.CallID} {
			if raw, ok := metadata[key]; ok {
				var value string
				if json.Unmarshal(raw, &value) != nil || value == "" || *dst != "" && *dst != value {
					return badParams
				}
				*dst = value
			}
		}
	}
	if !hasData && d.InteractionID == "" && d.CallID == "" {
		req.Action, req.Text = interop.Submit, text
		return nil
	}
	if !validIdentifier(d.InteractionID, 256) || !validIdentifier(d.CallID, 4096) {
		return badParams
	}
	if text != "" {
		if d.Freeform != "" || d.Decision != "" && d.Decision != "RESPOND" {
			return badParams
		}
		d.Freeform = text
	}
	if d.Decision == "" && (d.Freeform != "" || len(d.Selected) > 0) {
		d.Decision = "RESPOND"
	}
	if len(d.Freeform) > 8192 || len(d.Feedback) > 4096 || len(d.Selected) > 32 || len(d.ModifiedArgs) > 256<<10 {
		return badParams
	}
	for i, id := range d.Selected {
		if !validIdentifier(id, 128) {
			return badParams
		}
		for _, prev := range d.Selected[:i] {
			if prev == id {
				return badParams
			}
		}
	}
	switch d.Decision {
	case "RESPOND":
		if len(d.Selected) == 0 && strings.TrimSpace(d.Freeform) == "" || d.ModifiedArgs != nil || d.Feedback != "" {
			return badParams
		}
	case "APPROVE", "REJECT", "MODIFY_AND_APPROVE":
		if d.Freeform != "" || len(d.Selected) != 0 || d.Decision != "REJECT" && d.Feedback != "" {
			return badParams
		}
		if d.Decision == "MODIFY_AND_APPROVE" {
			if len(d.ModifiedArgs) == 0 || d.ModifiedArgs[0] != '{' {
				return badParams
			}
		} else if d.ModifiedArgs != nil {
			return badParams
		}
	default:
		return badParams
	}
	req.Action, req.Decision = interop.Respond, d
	return nil
}
