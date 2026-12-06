package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
)

func privateTraceJournal(c Config) (*recorder.Journal, error) {
	dir := c.Workspace
	for _, part := range []string{".lamp", "traces"} {
		dir = filepath.Join(dir, part)
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, api.ErrForbidden
		}
		if err := secureState(dir, c.EnableExec); err != nil {
			return nil, err
		}
	}
	return recorder.Open(dir, c.WorkspaceQuotaBytes)
}

func traceScope(q wire.DesktopRequest) recorder.Scope {
	return recorder.Scope{SessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: q.AgentVersion, RunID: q.RunID}
}

func (s *Server) recordBrowserTrace(ctx context.Context, q wire.DesktopRequest, t *flow.BrowserActionTrace) error {
	if t == nil || t.OperationID != q.OperationID || s.traces == nil {
		return api.ErrInvalid
	}
	return s.traces.Append(ctx, traceScope(q), t)
}

// Only the authenticated guest instance can read a trace. Checking the existing
// index must not create a session, advance its revision or revive a tombstone.
func (s *Server) getBrowserTrace(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var scope recorder.Scope
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4097))
	if err != nil || len(raw) > 4096 || r.URL.RawQuery != "" || r.URL.ForceQuery || !decodeBrowserJSON(raw, &scope) || !scope.Valid() || scope.SessionID != r.Header.Get(browserSessionHeader) {
		writeError(w, api.ErrInvalid)
		return
	}
	if s.traces == nil || s.sessions == nil {
		writeError(w, api.ErrForbidden)
		return
	}
	s.sessions.mu.Lock()
	entry := s.sessions.entries[strings.ToLower(scope.SessionID)]
	if s.sessions.closed || entry.Purged || entry.ID != scope.SessionID || entry.AgentID != scope.AgentID || entry.AgentVersion != scope.AgentVersion {
		s.sessions.mu.Unlock()
		writeError(w, api.ErrForbidden)
		return
	}
	rows, err := s.traces.Read(r.Context(), scope)
	s.sessions.mu.Unlock()
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, rows)
}

// GetBrowserTrace retrieves only the requested session, run and Agent revision.
// Do not send action arguments (especially input text) to a read endpoint.
func (c *Client) GetBrowserTrace(ctx context.Context, q wire.DesktopRequest) ([]flow.BrowserActionTrace, error) {
	scope := traceScope(q)
	if !scope.Valid() {
		return nil, api.ErrInvalid
	}
	body, _ := json.Marshal(scope)
	resp, err := c.doSession(ctx, http.MethodPost, "/v1/browser/trace", bytes.NewReader(body), scope.SessionID)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	const limit = recorder.MaxRunBytes + 4096
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var rows []flow.BrowserActionTrace
	if err != nil || len(raw) > limit || !decodeBrowserJSON(raw, &rows) || len(rows) == 0 {
		return nil, errBrowser
	}
	for i, t := range rows {
		if t.Validate() != nil || t.RunID != scope.RunID || t.SessionID != scope.SessionID || t.TraceID != scope.TraceID(t.OperationID) || t.Step != i+1 {
			return nil, errBrowser
		}
	}
	return rows, nil
}
