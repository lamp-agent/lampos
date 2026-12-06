package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// mcpHTTP belongs to one short-lived MCP protocol session. No cookies,
// session IDs, or response content are exchanged across owners.
type mcpHTTP struct {
	url       string
	token     string
	client    *http.Client
	sessionID string
}

func (h *mcpHTTP) request(ctx context.Context, method string, body io.Reader, lastEventID string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, h.url, body)
	if err != nil {
		return nil, errors.New("invalid MCP endpoint")
	}
	req.Header.Set("Accept", "application/json, text/event-stream")
	if method == http.MethodGet {
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	req.Header.Set("MCP-Protocol-Version", mcp.Version)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	if h.sessionID != "" {
		req.Header.Set("MCP-Session-Id", h.sessionID)
	}
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	telemetry.InjectTrace(ctx, req.Header)
	resp, err := h.client.Do(req)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, errors.New("MCP endpoint unavailable")
	}
	if resp.StatusCode/100 != 2 {
		resp.Body.Close()
		return nil, fmt.Errorf("MCP HTTP status %d", resp.StatusCode)
	}
	return resp, nil
}

func (h *mcpHTTP) Exchange(ctx context.Context, msg mcp.Message) (json.RawMessage, error) {
	body, err := json.Marshal(msg)
	if err != nil || len(body) > mcp.MaxMessage {
		return nil, errors.New("invalid outbound MCP message")
	}
	resp, err := h.request(ctx, http.MethodPost, bytes.NewReader(body), "")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if msg.Method == "initialize" {
		value := resp.Header.Get("MCP-Session-Id")
		if len(value) > 2048 || strings.IndexFunc(value, func(r rune) bool {
			return r < 0x21 || r > 0x7e
		}) >= 0 {
			return nil, errors.New("invalid MCP session identifier")
		}
		h.sessionID = value
	}
	if len(msg.ID) == 0 || msg.Method == "" {
		if resp.StatusCode != http.StatusAccepted {
			return nil, fmt.Errorf("MCP notification or client reply returned HTTP %d", resp.StatusCode)
		}
		return nil, nil
	}
	t, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		return nil, errors.New("missing MCP response media type")
	}
	switch t {
	case "application/json":
		data, err := io.ReadAll(io.LimitReader(resp.Body, mcp.MaxMessage+1))
		if err != nil {
			return nil, err
		}
		var reply mcp.Message
		if len(data) > mcp.MaxMessage || json.Unmarshal(data, &reply) != nil {
			return nil, errors.New("invalid MCP JSON response")
		}
		return reply.Reply(msg.ID)
	case "text/event-stream":
		return h.events(ctx, resp.Body, msg.ID)
	default:
		return nil, errors.New("unsupported MCP response media type")
	}
}

type eventCursor struct {
	lastID string
	retry  time.Duration
}

func (h *mcpHTTP) events(ctx context.Context, r io.Reader, id json.RawMessage) (json.RawMessage, error) {
	cursor := eventCursor{retry: time.Second}
	result, err := h.readEvents(ctx, r, id, &cursor)
	for errors.Is(err, io.ErrUnexpectedEOF) && cursor.lastID != "" {
		timer := time.NewTimer(cursor.retry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		// Resume the original response. Reposting tools/call could execute it twice.
		resp, resumeErr := h.request(ctx, http.MethodGet, nil, cursor.lastID)
		if resumeErr != nil {
			return nil, resumeErr
		}
		mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		if mediaType != "text/event-stream" {
			resp.Body.Close()
			return nil, errors.New("expected an MCP SSE stream on resume")
		}
		result, err = h.readEvents(ctx, resp.Body, id, &cursor)
		resp.Body.Close()
	}
	return result, err
}

func (h *mcpHTTP) readEvents(ctx context.Context, r io.Reader, id json.RawMessage, cursor *eventCursor) (json.RawMessage, error) {
	s := sse.NewLineScanner(r, mcp.MaxMessage)
	var data strings.Builder
	kind := ""
	eventID := cursor.lastID
	for s.Scan() {
		line := s.Text()
		switch {
		case line == "":
			// A priming event has an id and an empty data field. Only advance
			// the cursor at the event boundary so a partial event can be redelivered.
			cursor.lastID = eventID
			if data.Len() == 0 || data.String() == "\n" || (kind != "" && kind != "message") {
				data.Reset()
				kind = ""
				continue
			}
			var m mcp.Message
			if json.Unmarshal([]byte(data.String()), &m) != nil || m.JSONRPC != "2.0" {
				return nil, errors.New("invalid MCP SSE message")
			}
			data.Reset()
			kind = ""
			if m.Method == "" {
				return m.Reply(id)
			}
			if len(m.ID) > 0 {
				if _, err := h.Exchange(ctx, m.ServerReply()); err != nil {
					return nil, err
				}
			}
		case strings.HasPrefix(line, "data:"):
			value := strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " ")
			if data.Len()+len(value)+1 > mcp.MaxMessage {
				return nil, errors.New("MCP SSE event too large")
			}
			data.WriteString(value)
			data.WriteByte('\n')
		case strings.HasPrefix(line, "event:"):
			kind = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case line == "id" || strings.HasPrefix(line, "id:"):
			_, value, _ := strings.Cut(line, ":")
			if !strings.ContainsRune(value, '\x00') {
				eventID = strings.TrimPrefix(value, " ")
			}
		case strings.HasPrefix(line, "retry:"):
			value := strings.TrimPrefix(strings.TrimPrefix(line, "retry:"), " ")
			if millis, err := strconv.ParseUint(value, 10, 63); err == nil {
				// Saturate long delays so conversion to a duration cannot wrap.
				cursor.retry = time.Duration(min(millis, uint64((1<<63-1)/time.Millisecond))) * time.Millisecond
			}
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err := s.Err(); err != nil {
		var networkError net.Error
		if errors.As(err, &networkError) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return nil, io.ErrUnexpectedEOF
}

func (h *mcpHTTP) Close() error {
	if h.sessionID == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := h.request(ctx, http.MethodDelete, nil, "")
	h.sessionID = ""
	if resp != nil {
		resp.Body.Close()
	}
	return err
}
