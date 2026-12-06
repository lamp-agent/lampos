package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"mime"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/gateway/interop"
)

func listParams(p fields) bool {
	return only(p, "_meta", "cursor") && (p["cursor"] == nil || string(p["cursor"]) == `""`)
}

func prompts(c interop.Caller, q request) (any, *fault) {
	if q.Method == "prompts/list" {
		if !listParams(q.Params) {
			return nil, invalidParams
		}
		list := make([]object, 0, len(c.Policy.Prompts))
		for _, p := range c.Policy.Prompts {
			list = append(list, object{"name": p.Name, "description": p.Description, "arguments": []object{}})
		}
		return object{"prompts": list}, nil
	}
	if !only(q.Params, "name", "arguments", "_meta") {
		return nil, invalidParams
	}
	if raw := q.Params["arguments"]; raw != nil {
		args, ok := asObject(raw)
		if !ok || len(args) != 0 {
			return nil, invalidParams
		}
	}
	for _, p := range c.Policy.Prompts {
		if str(q.Params["name"]) == p.Name {
			return object{"description": p.Description, "messages": []object{{"role": "user", "content": textContent(p.Template)}}}, nil
		}
	}
	return nil, invalidParams
}

var opaqueID = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9:_.~-]{0,255}$`)

// Treat resource identifiers as an exact, closed grammar. They never become
// HTTP destinations, local file paths or independent session capabilities.
func resourceURI(uri string) (string, bool) {
	parts := strings.Split(uri, "/")
	if len(parts) < 4 || parts[0] != "lamp:" || parts[1] != "" || !opaqueID.MatchString(parts[3]) {
		return "", false
	}
	switch parts[2] {
	case "sessions":
		return parts[3], len(parts) == 6 && parts[4] == "canvases" && opaqueID.MatchString(parts[5])
	case "artifacts":
		return "", len(parts) == 4
	}
	return "", false
}

func resourceMetadata(r interop.Resource, sessionID string) (object, bool) {
	sid, ok := resourceURI(r.URI)
	if !ok || r.SessionID != "" && sid != "" && r.SessionID != sid ||
		sessionID != "" && (r.SessionID != "" && r.SessionID != sessionID || sid != "" && sid != sessionID) {
		return nil, false
	}
	if typ, _, err := mime.ParseMediaType(r.MIME); err != nil || !strings.Contains(typ, "/") {
		return nil, false
	}
	name := r.Name
	if name == "" {
		name = r.URI[strings.LastIndex(r.URI, "/")+1:]
	}
	return object{"uri": r.URI, "name": name, "mimeType": r.MIME}, true
}

func resourceData(r interop.Resource) object {
	item := object{"uri": r.URI, "mimeType": r.MIME}
	base, p, _ := mime.ParseMediaType(r.MIME)
	text := strings.HasPrefix(base, "text/") || base == "application/json" || strings.HasSuffix(base, "+json") ||
		base == "application/xml" || strings.HasSuffix(base, "+xml") || base == "application/javascript"
	if text && utf8.Valid(r.Data) && (p["charset"] == "" || strings.EqualFold(p["charset"], "UTF-8") || strings.EqualFold(p["charset"], "us-ascii")) {
		item["text"] = string(r.Data)
	} else {
		item["blob"] = base64.StdEncoding.EncodeToString(r.Data)
	}
	return item
}

func (s *Server) resources(ctx context.Context, c interop.Caller, q request) (any, *fault) {
	if q.Method == "resources/templates/list" {
		if !listParams(q.Params) {
			return nil, invalidParams
		}
		return object{"resourceTemplates": []object{}}, nil
	}
	if q.Method == "resources/read" {
		uri := str(q.Params["uri"])
		if _, ok := resourceURI(uri); !ok || !only(q.Params, "uri", "_meta") {
			return nil, invalidParams
		}
		// Even resources listed a moment ago must pass a fresh backend read.
		out, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Read, URI: uri})
		if err != nil || len(out.Resources) != 1 || out.Resources[0].URI != uri {
			return nil, resourceNotFound
		}
		r := out.Resources[0]
		if _, ok := resourceMetadata(r, ""); !ok {
			return nil, resourceNotFound
		}
		return object{"contents": []object{resourceData(r)}}, nil
	}
	sid := str(q.Params["session_id"])
	if !only(q.Params, "session_id", "cursor", "_meta") || (q.Params["session_id"] != nil && !opaqueID.MatchString(sid)) ||
		(q.Params["cursor"] != nil && string(q.Params["cursor"]) != `""`) {
		return nil, invalidParams
	}
	out, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.List, SessionID: sid})
	if err != nil {
		return nil, resourceNotFound
	}
	list := make([]object, 0, len(out.Resources))
	for _, r := range out.Resources {
		item, ok := resourceMetadata(r, sid)
		if !ok {
			return nil, internalError
		}
		list = append(list, item)
	}
	return object{"resources": list}, nil
}

func textContent(text string) object { return object{"type": "text", "text": text} }

// Keep task history, storage handles and raw resource bytes out of tool results.
func taskResult(t interop.Task) (any, *fault) {
	task := object{"task_id": t.ID, "session_id": t.SessionID, "status": t.Status}
	if len(t.Interaction) > 0 {
		if !json.Valid(t.Interaction) {
			return nil, internalError
		}
		task["interaction"] = t.Interaction
	}
	if t.Text != "" {
		task["text"] = t.Text
	}
	resources := make([]object, 0, len(t.Resources))
	for _, r := range t.Resources {
		item, ok := resourceMetadata(r, t.SessionID)
		if !ok {
			return nil, internalError
		}
		resources = append(resources, item)
	}
	task["resources"] = resources
	text := t.Text
	if text == "" || len(t.Interaction) > 0 {
		raw, _ := json.Marshal(task)
		text = string(raw)
	}
	content := []object{textContent(text)}
	for _, item := range resources {
		content = append(content, object{"type": "resource_link", "name": item["name"], "uri": item["uri"], "mimeType": item["mimeType"]})
	}
	return object{"content": content, "structuredContent": task, "isError": failedStatus(t.Status)}, nil
}
