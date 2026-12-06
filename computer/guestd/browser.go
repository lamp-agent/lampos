package guestd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image/png"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
)

const (
	browserRequestLimit = 16 << 10
	browserReplyLimit   = 6 << 20
	browserCallTimeout  = 10 * time.Second
)

var browserID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
var errBrowser = errors.New("guest browser unavailable")

// Chromium is on the guest loopback interface. Neither discovery nor the
// WebSocket handshake uses HTTP_PROXY or follows a redirect.
var localBrowserHTTP = &http.Client{
	Transport: &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		MaxIdleConns:           4,
		IdleConnTimeout:        15 * time.Second,
		ResponseHeaderTimeout:  3 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func browserOrigin(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Opaque != "" || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errBrowser
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return nil, errBrowser
	}
	host := u.Hostname()
	if host == "localhost" {
		host = "127.0.0.1"
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return nil, errBrowser
	}
	return &url.URL{Scheme: "http", Host: net.JoinHostPort(ip.String(), strconv.Itoa(port))}, nil
}

type cdpCommand struct {
	ID        int             `json:"id"`
	Method    string          `json:"method"`
	Params    json.RawMessage `json:"params,omitempty"`
	SessionID string          `json:"sessionId,omitempty"`
}

type cdpResult struct {
	ID     int             `json:"id"`
	Result json.RawMessage `json:"result"`
}

func decodeBrowserJSON(raw []byte, v any) bool {
	if !json.Valid(raw) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(v) == nil
}

func readBrowserCommand(raw []byte) (cdpCommand, bool) {
	var c cdpCommand
	if len(raw) > browserRequestLimit || !decodeBrowserJSON(raw, &c) || c.ID < 1 || c.ID > 1<<31-1 || c.SessionID != "" {
		return c, false
	}
	if len(c.Params) == 0 {
		c.Params = json.RawMessage("{}")
	}
	if c.Params[0] != '{' {
		return c, false
	}
	switch c.Method {
	case "Accessibility.getFullAXTree":
		var p struct {
			Depth   int    `json:"depth"`
			FrameID string `json:"frameId"`
		}
		return c, decodeBrowserJSON(c.Params, &p) && p.Depth >= 0 && p.Depth <= 64 && (p.FrameID == "" || browserID.MatchString(p.FrameID))
	case "DOM.getDocument":
		var p struct {
			Depth  int  `json:"depth"`
			Pierce bool `json:"pierce"`
		}
		return c, decodeBrowserJSON(c.Params, &p) && p.Depth >= 0 && p.Depth <= 64
	case "Page.getLayoutMetrics", "Page.getNavigationHistory":
		return c, decodeBrowserJSON(c.Params, &struct{}{})
	}
	return c, false
}

func browserCall(ctx context.Context, page *websocket.Conn, c cdpCommand) (cdpResult, error) {
	return observedBrowserCall(ctx, page, c, nil)
}

func observedBrowserCall(ctx context.Context, page *websocket.Conn, c cdpCommand, window *recorder.Window) (cdpResult, error) {
	request, err := json.Marshal(c)
	if err != nil || page.Write(ctx, websocket.MessageText, request) != nil {
		return cdpResult{}, errBrowser
	}
	limit := 128
	if window != nil {
		limit = 2048
	} // Resource events may precede the command response.
	for range limit {
		kind, data, err := page.Read(ctx)
		if err != nil || kind != websocket.MessageText {
			break
		}
		var reply cdpResult
		if json.Unmarshal(data, &reply) != nil {
			break
		}
		// Chromium can send unsolicited events while a command is pending.
		if reply.ID != c.ID {
			if reply.ID == 0 && window != nil {
				window.Observe(data)
			}
			continue
		}
		if len(reply.Result) == 0 || reply.Result[0] != '{' {
			break
		}
		return reply, nil
	}
	return cdpResult{}, errBrowser
}

func desktopBrowserCommand(q wire.DesktopRequest) (cdpCommand, bool) {
	c := cdpCommand{ID: 1}
	if q.ValidateBrowserTarget() != nil {
		return c, false
	}
	switch q.Action {
	case "navigate":
		u, err := url.Parse(q.URL)
		if err != nil || len(q.URL) > 8192 || u.Hostname() == "" || u.User != nil ||
			(u.Scheme != "http" && u.Scheme != "https") {
			return c, false
		}
		c.Method = "Page.navigate"
		c.Params, _ = json.Marshal(map[string]string{"url": q.URL})
	case "click", "type", "fill", "select", "press", "download", "extract", "hover", "scroll":
		// Bind the command to a fresh isolated execution context just before use.
		c.Method = "Runtime.evaluate"
	case "snapshot":
		c.Method, c.Params = "Accessibility.getFullAXTree", json.RawMessage(`{"depth":5}`)
	case "screenshot":
		c.Method, c.Params = "Page.captureScreenshot", json.RawMessage(`{"format":"png","captureBeyondViewport":false}`)
	case "cdp":
		raw, err := json.Marshal(cdpCommand{ID: 1, Method: q.Method, Params: q.Params})
		if err != nil {
			return c, false
		}
		return readBrowserCommand(raw)
	default:
		return c, false
	}
	return c, true
}

func screenshotData(result json.RawMessage) (string, []byte, error) {
	var shot struct{ Data string }
	if err := json.Unmarshal(result, &shot); err != nil {
		return "", nil, errBrowser
	}
	data, err := base64.StdEncoding.DecodeString(shot.Data)
	if _, pngErr := png.DecodeConfig(bytes.NewReader(data)); err != nil || pngErr != nil {
		return "", nil, errBrowser
	}
	return shot.Data, data, nil
}

// Browser returns the same JSON payload as the personal desktop action API.
func (c *Client) Browser(ctx context.Context, q wire.DesktopRequest) (json.RawMessage, error) {
	out, err := c.BrowserAction(ctx, q)
	return out.Data, err
}

func (c *Client) BrowserAction(ctx context.Context, q wire.DesktopRequest) (wire.DesktopResult, error) {
	var out wire.DesktopResult
	if !validSessionID(q.SessionID) || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 || q.RunID != "" && traceScope(q).TraceID(q.OperationID) == "" {
		return out, api.ErrInvalid
	}
	body, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	resp, err := c.doSession(ctx, http.MethodPost, "/v1/browser/action", bytes.NewReader(body), q.SessionID)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	const limit = (2 << 20) + (64 << 10)
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit || !decodeBrowserJSON(data, &out) || len(out.Data) == 0 {
		return wire.DesktopResult{}, errBrowser
	}
	if t := out.Trace; t != nil && (t.Validate() != nil || t.OperationID != q.OperationID || t.SessionID != q.SessionID || t.RunID != q.RunID || t.TraceID != traceScope(q).TraceID(q.OperationID)) {
		return wire.DesktopResult{}, errBrowser
	}
	return out, nil
}

func (s *Server) browser(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		http.Error(w, "unexpected query", http.StatusBadRequest)
		return
	}
	path := r.URL.Path
	switch path {
	case "/v1/browser/health", "/v1/browser/screenshot":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
	case "/v1/browser/action":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
	case "/v1/browser/cdp":
		if r.Method != http.MethodPost && !(r.Method == http.MethodGet && strings.EqualFold(r.Header.Get("Upgrade"), "websocket")) {
			w.Header().Set("Allow", "GET, POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
	default:
		http.NotFound(w, r)
		return
	}
	var command cdpCommand
	var action wire.DesktopRequest
	if r.Method == http.MethodPost {
		const actionLimit = 512 << 10 // Includes JSON escapes in the bounded text field.
		limit := int64(browserRequestLimit)
		if path == "/v1/browser/action" {
			limit = actionLimit
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		var ok bool
		if path == "/v1/browser/action" {
			if int64(len(body)) <= limit && decodeBrowserJSON(body, &action) {
				command, ok = desktopBrowserCommand(action)
			}
		} else {
			command, ok = readBrowserCommand(body)
		}
		if err != nil || !ok {
			http.Error(w, "invalid browser command", http.StatusBadRequest)
			return
		}
	}
	session := r.Header.Get(browserSessionHeader)
	if path != "/v1/browser/health" && (!validSessionID(session) || path == "/v1/browser/action" && action.SessionID != session) {
		http.Error(w, "invalid browser session", http.StatusBadRequest)
		return
	}
	if path == "/v1/browser/health" {
		page, err := dialBrowserPage(r.Context(), s.cfg.BrowserURL)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			defer page.CloseNow()
		}
		_ = json.NewEncoder(w).Encode(struct {
			Ready bool `json:"ready"`
		}{err == nil})
		return
	}
	if path != "/v1/browser/action" {
		action.AgentID = r.Header.Get("X-Lamp-Browser-Agent")
		action.AgentVersion, _ = strconv.Atoi(r.Header.Get("X-Lamp-Browser-Agent-Version"))
	}
	if !api.ValidAgentID(action.AgentID) || action.AgentVersion < 1 {
		http.Error(w, "invalid browser agent", http.StatusBadRequest)
		return
	}
	if path == "/v1/browser/action" {
		if action.RunID != "" && (s.traces == nil || traceScope(action).TraceID(action.OperationID) == "") {
			writeError(w, api.ErrInvalid)
			return
		}
		unlock, err := s.tabs.lock(r.Context(), session)
		if err != nil {
			writeError(w, err)
			return
		}
		defer unlock()
	}
	if s.sessions != nil {
		_, release, err := s.sessions.acquireForAgent(session, action.SessionKind, action.SessionTitle, action.AgentID, action.AgentVersion)
		if err != nil {
			http.Error(w, "session unavailable", http.StatusConflict)
			return
		}
		defer release()
	}
	page, err := s.tabs.dial(r.Context(), s.cfg.BrowserURL, session)
	if errors.Is(err, ErrJobCapacity) {
		http.Error(w, "too many open session tabs", http.StatusTooManyRequests)
		return
	}
	if err != nil {
		http.Error(w, "guest browser unavailable", http.StatusServiceUnavailable)
		return
	}
	defer page.CloseNow()
	if path == "/v1/browser/cdp" && r.Method == http.MethodGet {
		s.browserSocket(w, r, page)
		return
	}
	done := s.beginActivity()
	defer done()
	ctx, cancel := context.WithTimeout(r.Context(), browserCallTimeout)
	defer cancel()
	if path == "/v1/browser/screenshot" {
		command, _ = desktopBrowserCommand(wire.DesktopRequest{Action: "screenshot"})
	}
	if path == "/v1/browser/action" {
		data, t, err := s.browserAction(ctx, page, action)
		if errors.Is(err, api.ErrConflict) || errors.Is(err, api.ErrForbidden) {
			writeError(w, err)
			return
		}
		if err != nil || len(data) > 2<<20 {
			http.Error(w, "guest browser action failed", http.StatusBadGateway)
			return
		}
		if t != nil {
			if err = s.recordBrowserTrace(ctx, action, t); err != nil {
				// The effect already happened. A missing receipt disqualifies
				// this run from compilation, but cannot justify another click.
				if !errors.Is(err, recorder.ErrFull) {
					slog.WarnContext(ctx, "browser trace unavailable after action")
				}
				t = nil
			}
		}
		writeJSON(w, wire.DesktopResult{Data: data, Trace: t})
		return
	}
	out, err := browserCall(ctx, page, command)
	if err != nil {
		http.Error(w, "guest browser command failed", http.StatusBadGateway)
		return
	}
	if path == "/v1/browser/screenshot" {
		_, data, err := screenshotData(out.Result)
		if err != nil {
			http.Error(w, "invalid screenshot", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(data)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *Server) browserSocket(w http.ResponseWriter, r *http.Request, page *websocket.Conn) {
	client, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer client.CloseNow()
	client.SetReadLimit(browserRequestLimit)
	// An open socket with no commands is idle. The next connection discovers
	// a fresh target after the current one closes or the browser restarts.
	for {
		wait, end := context.WithTimeout(r.Context(), time.Minute)
		kind, body, err := client.Read(wait)
		end()
		if err != nil {
			return
		}
		command, ok := readBrowserCommand(body)
		if kind != websocket.MessageText || !ok {
			_ = client.Close(websocket.StatusPolicyViolation, "invalid browser command")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), browserCallTimeout)
		done := s.beginActivity()
		out, err := browserCall(ctx, page, command)
		if err == nil {
			err = wsjson.Write(ctx, client, out)
		}
		done()
		cancel()
		if err != nil {
			return
		}
	}
}
