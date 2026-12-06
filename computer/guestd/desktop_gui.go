package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

const desktopGUIPath = "/v1/desktop/gui"

func (s *Server) desktopGUI(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.EnableDesktop {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	var q wire.DesktopRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if dec.Decode(&q) != nil || dec.Decode(&struct{}{}) != io.EOF || r.URL.RawQuery != "" || r.URL.ForceQuery || q.TimeoutMS < 0 ||
		q.SessionID != r.Header.Get(browserSessionHeader) || !validSessionID(q.SessionID) || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 {
		writeError(w, api.ErrInvalid)
		return
	}
	raw, err := q.MarshalDesktopGUI()
	if err != nil {
		writeError(w, err)
		return
	}
	timeout := 15 * time.Second
	if q.TimeoutMS > 0 && q.TimeoutMS < int(timeout.Milliseconds()) {
		timeout = time.Duration(q.TimeoutMS) * time.Millisecond
	}
	ctx, stop := context.WithTimeout(r.Context(), timeout)
	defer stop()
	select {
	case s.desktopGate <- struct{}{}:
		defer func() { <-s.desktopGate }()
	case <-ctx.Done():
		writeError(w, ctx.Err())
		return
	}
	if err := ctx.Err(); err != nil {
		writeError(w, err)
		return
	}
	cwd, release, err := s.sessions.acquireForAgent(q.SessionID, q.SessionKind, q.SessionTitle, q.AgentID, q.AgentVersion)
	if err != nil {
		writeError(w, err)
		return
	}
	defer release()
	defer s.beginActivity()()
	data, err := s.desktopRun(ctx, cwd, raw, desktopGUILimit(q.Action))
	if err != nil {
		if errors.Is(err, api.ErrUnavailable) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writeError(w, err)
		return
	}
	if q.ValidateDesktopGUIResult(data) != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func desktopGUILimit(action string) int {
	if action == wire.DesktopSnapshotAction {
		return wire.MaxDesktopSnapshotBytes
	}
	return 1024
}

type desktopHelperOutput struct {
	data  bytes.Buffer
	limit int
}

func (o *desktopHelperOutput) Write(b []byte) (int, error) {
	k := min(len(b), o.limit-o.data.Len())
	_, _ = o.data.Write(b[:k])
	return len(b), nil
}

func runDesktopHelper(ctx context.Context, cwd string, raw []byte, limit int) ([]byte, error) {
	cmd, err := prepareJobProcess(ctx, cwd, []string{"/usr/bin/python3", "-I", "/opt/lamp/desktop.py"})
	if err != nil {
		return nil, api.ErrUnavailable
	}
	out := &desktopHelperOutput{limit: limit + 1}
	cmd.Env = append(cmd.Env, "DISPLAY=:1", "XDG_RUNTIME_DIR=/tmp/lamp-xdg")
	cmd.Stdin, cmd.Stdout = bytes.NewReader(raw), out
	if err := runJobProcess(cmd); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var exited *exec.ExitError
		if errors.As(err, &exited) && exited.ExitCode() == 2 {
			return nil, api.ErrInvalid
		}
		return nil, api.ErrUnavailable
	}
	if out.data.Len() > limit {
		return nil, api.ErrUnavailable
	}
	return out.data.Bytes(), nil
}

func (c *Client) DesktopGUI(ctx context.Context, q wire.DesktopRequest) (json.RawMessage, error) {
	if !validSessionID(q.SessionID) || !api.ValidAgentID(q.AgentID) || q.AgentVersion < 1 {
		return nil, api.ErrInvalid
	}
	if _, err := q.MarshalDesktopGUI(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	resp, err := c.doSession(ctx, http.MethodPost, desktopGUIPath, bytes.NewReader(body), q.SessionID)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, int64(desktopGUILimit(q.Action))+1))
	if err != nil || q.ValidateDesktopGUIResult(data) != nil {
		return nil, api.ErrUnavailable
	}
	return json.RawMessage(data), nil
}
