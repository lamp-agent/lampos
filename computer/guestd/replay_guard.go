package guestd

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strings"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func replayLoopback(domain string) bool { return strings.HasPrefix(domain, "127.0.0.1:") }

// Expectations and diagnostics never carry a query. The browser may issue a
// same-origin request with a query (for example, a search) during a replay.
func replayAllowed(raw string, domains []string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.User == nil && u.Opaque == "" && !strings.Contains(raw, "\\") &&
		slices.Contains(domains, u.Host) && (u.Scheme == "https" || u.Scheme == "http" && replayLoopback(u.Host))
}

// Intercept on an independent connection to the already locked target so that
// redirects, form submissions and XHR are checked while an action is awaiting
// a CDP response. Never deliver request headers, bodies or URLs to the child.
// Disconnecting the interceptor cancels the replay, not the retained tab.
func (s *Server) guardReplay(parent context.Context, session string, domains []string) (context.Context, func(), error) {
	s.tabs.mu.Lock()
	target, ok := s.tabs.bySession[session]
	s.tabs.mu.Unlock()
	if !ok {
		return nil, nil, errBrowser
	}
	conn, err := target.dial(parent)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	ready, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		interceptReplay(ctx, conn, ready, domains)
	}()
	stop := func() { cancel(); _ = conn.CloseNow(); <-done }
	select {
	case <-ready:
		return ctx, stop, nil
	case <-ctx.Done():
		stop()
		return nil, nil, errBrowser
	}
}

func interceptReplay(ctx context.Context, conn *websocket.Conn, ready chan struct{}, domains []string) {
	if wsjson.Write(ctx, conn, cdpCommand{ID: 1, Method: "Fetch.enable", Params: json.RawMessage(`{"patterns":[{"urlPattern":"*","requestStage":"Request"}]}`)}) != nil {
		return
	}
	nextID := 2
	for {
		var result struct {
			ID     int             `json:"id"`
			Method string          `json:"method"`
			Error  json.RawMessage `json:"error"`
			Params struct {
				RequestID string `json:"requestId"`
				Request   struct {
					URL string `json:"url"`
				} `json:"request"`
			} `json:"params"`
		}
		if wsjson.Read(ctx, conn, &result) != nil || len(result.Error) != 0 {
			return
		}
		if result.ID == 1 {
			if ready == nil {
				return
			}
			close(ready)
			ready = nil
			continue
		}
		if result.Method != "Fetch.requestPaused" {
			continue
		}
		if result.Params.RequestID == "" {
			return
		}
		params := map[string]string{"requestId": result.Params.RequestID}
		method := "Fetch.continueRequest"
		if !replayAllowed(result.Params.Request.URL, domains) {
			method = "Fetch.failRequest"
			params["errorReason"] = "BlockedByClient"
		}
		payload, _ := json.Marshal(params)
		if wsjson.Write(ctx, conn, cdpCommand{ID: nextID, Method: method, Params: payload}) != nil {
			return
		}
		nextID++
	}
}
