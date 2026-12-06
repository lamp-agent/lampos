package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestDesktopGUIBindsSessionAndValidatesBeforeRunningHelper(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{InstanceID: "gui", Token: strings.Repeat("k", 40), Workspace: filepath.Join(dir, "work"), StateDir: filepath.Join(dir, "state"), EnableDesktop: true}
	s, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	calls := 0
	s.desktopRun = func(ctx context.Context, cwd string, data []byte, limit int) ([]byte, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok || cwd != filepath.Join(s.cfg.Workspace, "sessions", "task") || limit != 1024 || string(data) != `{"action":"click","x":0,"y":32}` {
			t.Fatalf("unexpected helper invocation: %s %s %d", cwd, data, limit)
		}
		return []byte(`{"ok":true}`), nil
	}
	x, y := 0, 32
	q := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 2, SessionID: "task", Action: wire.DesktopInputAction,
		DesktopAction: &wire.DesktopActionRequest{Action: "click", X: &x, Y: &y}}
	request := func(q wire.DesktopRequest, boundSession string, want int) {
		t.Helper()
		body, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, desktopGUIPath, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		req.Header.Set("X-Lamp-Instance", cfg.InstanceID)
		req.Header.Set(browserSessionHeader, boundSession)
		out := httptest.NewRecorder()
		s.Handler().ServeHTTP(out, req)
		if out.Code != want {
			t.Fatalf("HTTP %d, want %d: %s", out.Code, want, out.Body)
		}
	}
	request(q, "other", http.StatusBadRequest)
	q.DesktopAction.X = nil
	request(q, q.SessionID, http.StatusBadRequest)
	q.DesktopAction.X = &x
	q.Command = "/bin/sh"
	request(q, q.SessionID, http.StatusBadRequest)
	q.Command = ""
	request(q, q.SessionID, http.StatusOK)
	q.AgentVersion--
	request(q, q.SessionID, http.StatusConflict)
	if calls != 1 {
		t.Fatalf("helper invoked %d times, want one", calls)
	}
	q.AgentVersion++
	s.desktopRun = func(context.Context, string, []byte, int) ([]byte, error) {
		return []byte(`{"ok":true,"window_title":"untrusted observation"}`), nil
	}
	request(q, q.SessionID, http.StatusServiceUnavailable)
}
