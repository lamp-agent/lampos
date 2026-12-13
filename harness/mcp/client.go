// Package mcp integrates operator-approved Model Context Protocol tools.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

const Version = "2025-11-25"
const StatelessVersion = "2026-07-28"
const Auto = "auto"
const MaxMessage = 2 << 20

// ErrLegacy is returned only by an HTTP discovery probe that received a
// legacy HTTP 400. Transport failures and authentication errors never qualify.
var ErrLegacy = errors.New("MCP legacy discovery response")

// HTTPBinding owns the header mirror required by the 2026 HTTP binding.
type HTTPBinding interface {
	SetProtocol(string)
	AcceptSchema(string, json.RawMessage) bool
}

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

// A session belongs to an exclusive checkout. A tool invocation is never replayed.
type session struct {
	t          Transport
	next       int
	modern     bool
	freshUntil time.Time
	revision   uint64
}

func (s *session) catalogRevision() uint64 {
	if t, ok := s.t.(interface{ CatalogRevision() uint64 }); ok {
		return t.CatalogRevision()
	}
	return 0
}

func open(ctx context.Context, owner api.Scope, server Server) (*session, error) {
	t, err := server.Connect(ctx, owner)
	if err != nil {
		return nil, err
	}
	s := &session{t: t}
	if server.Protocol == StatelessVersion || server.Protocol == Auto {
		s.modern = true
		if pipe, ok := t.(*stdio); ok {
			pipe.modern = true
		}
		http, isHTTP := t.(HTTPBinding)
		probe := ctx
		if isHTTP {
			http.SetProtocol(StatelessVersion)
		} else if server.Protocol == Auto {
			// Some old stdio servers ignore all messages before initialize.
			var cancel context.CancelFunc
			probe, cancel = context.WithTimeout(ctx, min(server.Timeout/3, 2*time.Second))
			defer cancel()
		}
		result, err := s.request(probe, "server/discover", map[string]any{})
		if err == nil {
			var discovery struct {
				Supported    []string `json:"supportedVersions"`
				Capabilities struct {
					Tools *struct{} `json:"tools"`
				} `json:"capabilities"`
			}
			if json.Unmarshal(result, &discovery) != nil || !slices.Contains(discovery.Supported, StatelessVersion) || discovery.Capabilities.Tools == nil {
				_ = t.Close()
				return nil, errors.New("invalid MCP discovery or missing tool capability")
			}
			return s, nil
		}
		var rpc *RPCError
		known := errors.As(err, &rpc) && ModernError(rpc.Code)
		if ctx.Err() != nil || server.Protocol != Auto || known || isHTTP && !errors.Is(err, ErrLegacy) {
			_ = t.Close()
			return nil, err
		}
		if isHTTP {
			http.SetProtocol(Version)
		} else if rpc == nil {
			// A late probe reply must not be mistaken for the initialize result.
			_ = t.Close()
			t, err = server.Connect(ctx, owner)
			if err != nil {
				return nil, err
			}
			s = &session{t: t}
		}
		s.modern = false
		if pipe, ok := t.(*stdio); ok {
			pipe.modern = false
		}
	}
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

func ModernError(code int) bool {
	return code == -32020 || code == -32021 || code == -32022
}

// marshalParams owns the protocol envelope for both stdio and HTTP. Never
// merge model-supplied arguments or ambient baggage into protocol metadata.
func marshalParams(ctx context.Context, params map[string]any) (json.RawMessage, error) {
	if parent, state := telemetry.Serialize(ctx); parent != "" {
		if params == nil {
			params = make(map[string]any)
		}
		meta, _ := params["_meta"].(map[string]any)
		if meta == nil {
			meta = make(map[string]any)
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
	if s.modern {
		meta, _ := params["_meta"].(map[string]any)
		if meta == nil {
			meta = make(map[string]any)
			params["_meta"] = meta
		}
		meta["io.modelcontextprotocol/protocolVersion"] = StatelessVersion
		meta["io.modelcontextprotocol/clientCapabilities"] = struct{}{}
		meta["io.modelcontextprotocol/clientInfo"] = map[string]string{"name": "LampOS", "version": "1"}
	}
	body, err := marshalParams(ctx, params)
	if err != nil {
		return nil, err
	}
	result, err := s.t.Exchange(ctx, Message{JSONRPC: "2.0", ID: id, Method: method, Params: body})
	if err != nil && ctx.Err() != nil {
		// Initialization cannot be cancelled with a protocol notification.
		_, http := s.t.(HTTPBinding)
		if method != "initialize" && method != "server/discover" && !(s.modern && http) {
			cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
			defer cancel()
			params, _ := marshalParams(cancelCtx, map[string]any{"requestId": s.next, "reason": "caller cancelled"})
			_, _ = s.t.Exchange(cancelCtx, Message{JSONRPC: "2.0", Method: "notifications/cancelled", Params: params})
		}
		return nil, ctx.Err()
	}
	if err == nil && s.modern {
		var envelope struct {
			Type string `json:"resultType"`
		}
		if json.Unmarshal(result, &envelope) != nil || envelope.Type != "complete" {
			return nil, errors.New("unsupported or incomplete MCP result")
		}
	}
	return result, err
}

var remoteName = regexp.MustCompile("^[A-Za-z0-9_.-]{1,128}$")

func (s *session) list(ctx context.Context, granted map[string]toolGrant) ([]providers.ToolDefinition, error) {
	var out []providers.ToolDefinition
	s.revision = s.catalogRevision()
	total := 0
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
			TTL    *int64 `json:"ttlMs"`
			Scope  string `json:"cacheScope"`
		}
		if json.Unmarshal(body, &reply) != nil || reply.Tools == nil {
			return nil, errors.New("invalid MCP tools/list result")
		}
		// Every page is private to this binding, even when marked public.
		ttl := 30 * time.Second
		if reply.TTL != nil {
			ttl = time.Duration(max(0, min(*reply.TTL, 300000))) * time.Millisecond
		} else if s.modern {
			ttl = 0
		}
		if reply.Scope != "" && reply.Scope != "private" && reply.Scope != "public" {
			ttl = 0
		}
		if until := time.Now().Add(ttl); page == 0 || until.Before(s.freshUntil) {
			s.freshUntil = until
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
			if http, ok := s.t.(HTTPBinding); s.modern && ok && !http.AcceptSchema(tool.Name, tool.Input) {
				continue
			}
			total += len(tool.Description) + len(tool.Input)
			if total > MaxMessage {
				return nil, errors.New("MCP granted schema budget exceeded")
			}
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
		params["_meta"] = map[string]any{"lamp.ai/idempotency-key": key}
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
