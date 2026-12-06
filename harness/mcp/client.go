// Package mcp integrates operator-approved Model Context Protocol tools.
// Version is the session-based protocol revision implemented by this client.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

const Version = "2025-11-25"
const MaxMessage = 2 << 20

type Message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Failure text supplied by upstream may include server credentials or reflected arguments.
func (e *RPCError) Error() string {
	return fmt.Sprintf("MCP request failed (code %d)", e.Code)
}

func (m Message) Reply(id json.RawMessage) (json.RawMessage, error) {
	if m.JSONRPC != "2.0" || m.Method != "" || string(m.ID) != string(id) ||
		(m.Error != nil) == (len(m.Result) != 0) {
		return nil, errors.New("invalid MCP response envelope")
	}
	if m.Error != nil {
		return nil, m.Error
	}
	return m.Result, nil
}

// ServerReply answers protocol pings; this client advertises no server-initiated features.
func (m Message) ServerReply() Message {
	reply := Message{JSONRPC: "2.0", ID: m.ID}
	if m.Method == "ping" {
		reply.Result = json.RawMessage("{}")
	} else {
		reply.Error = &RPCError{Code: -32601, Message: "Method not supported"}
	}
	return reply
}

type Transport interface {
	Exchange(context.Context, Message) (json.RawMessage, error)
	Close() error
}

type Connect func(context.Context, api.Scope) (Transport, error)

// A session is private to a single owner's discovery or invocation. Pagination
// runs in the same session. A tool invocation is never replayed automatically.
type session struct {
	t    Transport
	next int
}

func open(ctx context.Context, owner api.Scope, connect Connect) (*session, error) {
	t, err := connect(ctx, owner)
	if err != nil {
		return nil, err
	}
	s := &session{t: t}
	params := map[string]any{"protocolVersion": Version, "capabilities": map[string]any{},
		"clientInfo": map[string]string{"name": "lamp", "version": "0.3"}}
	result, err := s.request(ctx, "initialize", params)
	if err != nil {
		t.Close()
		return nil, err
	}
	var init struct {
		Protocol     string `json:"protocolVersion"`
		Capabilities struct {
			Tools *struct{} `json:"tools"`
		} `json:"capabilities"`
	}
	if json.Unmarshal(result, &init) != nil || init.Protocol != Version || init.Capabilities.Tools == nil {
		t.Close()
		return nil, errors.New("MCP server has incompatible protocol or missing tool capability")
	}
	notification, _ := marshalParams(ctx, nil)
	_, err = t.Exchange(ctx, Message{JSONRPC: "2.0", Method: "notifications/initialized", Params: notification})
	if err != nil {
		t.Close()
		return nil, err
	}
	return s, nil
}

// marshalParams owns the protocol envelope for both stdio and HTTP. Never
// merge model-supplied arguments or ambient baggage into protocol metadata.
func marshalParams(ctx context.Context, params map[string]any) (json.RawMessage, error) {
	if parent, state := telemetry.Serialize(ctx); parent != "" {
		if params == nil {
			params = make(map[string]any)
		}
		meta, _ := params["_meta"].(map[string]string)
		if meta == nil {
			meta = make(map[string]string)
			params["_meta"] = meta
		}
		meta["traceparent"] = parent
		if state != "" {
			meta["tracestate"] = state
		}
	}
	if params == nil {
		return nil, nil
	}
	return json.Marshal(params)
}

func (s *session) request(ctx context.Context, method string, params map[string]any) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.next++
	id, _ := json.Marshal(s.next)
	body, err := marshalParams(ctx, params)
	if err != nil {
		return nil, err
	}
	result, err := s.t.Exchange(ctx, Message{JSONRPC: "2.0", ID: id, Method: method, Params: body})
	if err != nil && ctx.Err() != nil {
		// Initialization cannot be cancelled with a protocol notification.
		if method != "initialize" {
			cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
			defer cancel()
			params, _ := marshalParams(cancelCtx, map[string]any{"requestId": s.next, "reason": "caller cancelled"})
			_, _ = s.t.Exchange(cancelCtx, Message{JSONRPC: "2.0", Method: "notifications/cancelled", Params: params})
		}
		return nil, ctx.Err()
	}
	return result, err
}

var remoteName = regexp.MustCompile("^[A-Za-z0-9_.-]{1,128}$")

func (s *session) list(ctx context.Context, granted map[string]toolGrant) ([]providers.ToolDefinition, error) {
	var out []providers.ToolDefinition
	seenCursor, seenTool := map[string]bool{}, map[string]bool{}
	cursor := ""
	for page := 0; page < 128; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		body, err := s.request(ctx, "tools/list", params)
		if err != nil {
			return nil, err
		}
		var reply struct {
			Tools *[]struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Input       json.RawMessage `json:"inputSchema"`
			} `json:"tools"`
			Cursor string `json:"nextCursor"`
		}
		if json.Unmarshal(body, &reply) != nil || reply.Tools == nil {
			return nil, errors.New("invalid MCP tools/list result")
		}
		for _, tool := range *reply.Tools {
			grant, ok := granted[tool.Name]
			if !ok {
				continue
			}
			var schema struct {
				Type string `json:"type"`
			}
			if seenTool[tool.Name] || json.Unmarshal(tool.Input, &schema) != nil || schema.Type != "object" {
				return nil, errors.New("invalid or duplicate MCP tool definition")
			}
			seenTool[tool.Name] = true
			out = append(out, providers.ToolDefinition{Name: grant.alias, Description: tool.Description, Parameters: tool.Input, UntrustedOutput: grant.untrusted})
		}
		cursor = reply.Cursor
		if cursor == "" {
			return out, nil
		}
		if seenCursor[cursor] {
			return nil, errors.New("repeated MCP pagination cursor")
		}
		seenCursor[cursor] = true
	}
	return nil, errors.New("MCP pagination limit exceeded")
}

func (s *session) call(ctx context.Context, name, args string) (json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if len(args) > MaxMessage || json.Unmarshal([]byte(args), &obj) != nil || obj == nil {
		return nil, fmt.Errorf("%w: MCP tool arguments need an object", api.ErrInvalid)
	}
	params := map[string]any{"name": name, "arguments": obj}
	if key := api.ToolIdempotencyKeyFromContext(ctx); key != "" {
		params["_meta"] = map[string]string{"lamp.ai/idempotency-key": key}
	}
	body, err := s.request(ctx, "tools/call", params)
	if err != nil {
		return nil, err
	}
	var result struct {
		Content    *[]json.RawMessage `json:"content"`
		Structured json.RawMessage    `json:"structuredContent,omitempty"`
		IsError    bool               `json:"isError,omitempty"`
	}
	if json.Unmarshal(body, &result) != nil || result.Content == nil {
		return nil, errors.New("invalid MCP tools/call result")
	}
	// Preserve tool-level error evidence for the model while excluding private _meta.
	for index, b := range *result.Content {
		var fields map[string]json.RawMessage
		var kind string
		if json.Unmarshal(b, &fields) != nil || json.Unmarshal(fields["type"], &kind) != nil || strings.TrimSpace(kind) == "" {
			return nil, errors.New("invalid MCP tool content block")
		}
		if _, private := fields["_meta"]; private {
			delete(fields, "_meta")
			(*result.Content)[index], err = json.Marshal(fields)
			if err != nil {
				return nil, err
			}
		}
	}
	return json.Marshal(result)
}
