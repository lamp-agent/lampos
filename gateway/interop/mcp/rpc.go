// Package mcp exposes a lamp Agent over the session-based MCP Streamable HTTP
// binding. The authenticated gateway supplies the caller on every request.
package mcp

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	Version       = "2025-11-25"
	maxRequest    = 1 << 20
	sessionHeader = "Mcp-Session-Id"
	versionHeader = "MCP-Protocol-Version"
)

type object = map[string]any
type fields = map[string]json.RawMessage

type request struct {
	ID                      json.RawMessage
	Method                  string
	Params                  fields
	Token                   json.RawMessage
	TraceParent, TraceState string
}

type fault struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

var (
	parseError       = &fault{-32700, "Parse error"}
	invalidRequest   = &fault{-32600, "Invalid Request"}
	methodNotFound   = &fault{-32601, "Method not found"}
	invalidParams    = &fault{-32602, "Invalid params"}
	internalError    = &fault{-32603, "Internal error"}
	resourceNotFound = &fault{-32002, "Resource not found"}
)

func response(id json.RawMessage, result any, err *fault) object {
	msg := object{"jsonrpc": "2.0", "id": id}
	if err != nil {
		msg["error"] = err
	} else {
		msg["result"] = result
	}
	return msg
}

func sendJSON(w http.ResponseWriter, status int, msg any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(msg)
}

// Reject duplicate keys (including their escaped spellings) at every depth.
// Go's usual last-key-wins decoding cannot safely disambiguate task approvals.
func unambiguous(d *json.Decoder, depth int) bool {
	if depth > 32 {
		return false
	}
	t, err := d.Token()
	if err != nil {
		return false
	}
	switch t {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			name, err := d.Token()
			k, ok := name.(string)
			if err != nil || !ok || seen[k] || !unambiguous(d, depth+1) {
				return false
			}
			seen[k] = true
		}
		t, err = d.Token()
		return err == nil && t == json.Delim('}')
	case json.Delim('['):
		for d.More() {
			if !unambiguous(d, depth+1) {
				return false
			}
		}
		t, err = d.Token()
		return err == nil && t == json.Delim(']')
	}
	return true
}

func asObject(raw json.RawMessage) (fields, bool) {
	var obj fields
	returnObject := json.Unmarshal(raw, &obj) == nil && obj != nil
	return obj, returnObject
}
func only(f fields, names ...string) bool {
	for key := range f {
		known := false
		for _, name := range names {
			if name == key {
				known = true
				break
			}
		}
		if !known {
			return false
		}
	}
	return true
}

func str(raw json.RawMessage) string {
	var v string
	if json.Unmarshal(raw, &v) != nil {
		return ""
	}
	return v
}

func identifier(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || len(raw) > 512 {
		return "", false
	}
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return "", false
		}
		return "s:" + s, true
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	return "i:" + strconv.FormatInt(n, 10), err == nil
}

func parse(raw []byte) (request, *fault) {
	var q request
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return q, parseError
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !unambiguous(d, 0) {
		return q, invalidRequest
	}
	f, ok := asObject(raw)
	if !ok || str(f["jsonrpc"]) != "2.0" || !only(f, "jsonrpc", "id", "method", "params") {
		return q, invalidRequest
	}
	q.Method = str(f["method"])
	if q.Method == "" || len(q.Method) > 128 {
		return q, invalidRequest
	}
	if id, has := f["id"]; has {
		if _, ok := identifier(id); !ok {
			return q, invalidRequest
		}
		q.ID = id
	}
	if p, has := f["params"]; has {
		if q.Params, ok = asObject(p); !ok {
			return q, invalidParams
		}
	}
	if meta, has := q.Params["_meta"]; has {
		fields, ok := asObject(meta)
		if !ok {
			return q, invalidParams
		}
		q.TraceParent = str(fields["traceparent"])
		q.TraceState = str(fields["tracestate"])
		if token, has := fields["progressToken"]; has {
			if _, ok := identifier(token); !ok {
				return q, invalidParams
			}
			q.Token = token
		}
	}
	return q, nil
}

func accepts(h http.Header, want string) bool {
	for _, value := range h.Values("Accept") {
		for _, item := range strings.Split(value, ",") {
			typ, p, err := mime.ParseMediaType(strings.TrimSpace(item))
			if err != nil || typ != want {
				continue
			}
			if q, ok := p["q"]; ok {
				n, err := strconv.ParseFloat(q, 64)
				if err != nil || !(n > 0 && n <= 1) {
					continue
				}
			}
			return true
		}
	}
	return false
}

// Native MCP hosts normally omit Origin. A browser must be same-origin.
// Do not derive authority from client-supplied forwarding headers.
func sameOrigin(r *http.Request, publicOrigin string) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	if len(origins) != 1 {
		return false
	}
	u, err := url.Parse(origins[0])
	if err != nil || u.Opaque != "" || u.User != nil || u.Host == "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(origins[0], "#") {
		return false
	}
	// The gateway sets this response header from its pinned public origin.
	// It is independent of any incoming request header or proxy hint.
	if publicOrigin != "" {
		return strings.EqualFold(origins[0], publicOrigin)
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return u.Scheme == scheme && strings.EqualFold(u.Host, r.Host)
}

func readRequest(w http.ResponseWriter, r *http.Request) (request, bool) {
	if !accepts(r.Header, "application/json") || !accepts(r.Header, "text/event-stream") {
		w.WriteHeader(http.StatusNotAcceptable)
		return request{}, false
	}
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" || len(r.Header.Values("Content-Type")) != 1 {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return request{}, false
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequest+1))
	if len(raw) > maxRequest {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return request{}, false
	}
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return request{}, false
	}
	q, e := parse(raw)
	if e != nil {
		sendJSON(w, http.StatusBadRequest, response(q.ID, nil, e))
		return q, false
	}
	return q, true
}
