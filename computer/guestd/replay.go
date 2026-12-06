package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type replayPlan struct {
	manifest browserflow.Manifest
	inputs   map[string]string
}

// The installer's digest proves content identity, not that this is a reviewed
// program. Compare every byte and every path before granting the step protocol.
func (b *bundleStore) replayPlan(q ExecRequest, allowLoopback bool) (*replayPlan, error) {
	dir, err := os.OpenRoot(b.directory(q.Skill.Digest))
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	files := map[string]string{}
	err = fs.WalkDir(dir.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch name {
		case ".", "scripts", "references":
			if !d.IsDir() {
				return api.ErrForbidden
			}
			return nil
		case ".ready", "SKILL.md", browserflow.ScriptPath, browserflow.ManifestPath:
		default:
			return api.ErrForbidden
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0222 != 0 || info.Size() > skillbundle.MaxFile {
			return api.ErrForbidden
		}
		data, err := fs.ReadFile(dir.FS(), name)
		if err != nil {
			return err
		}
		if name == ".ready" {
			if string(data) != q.Skill.Name {
				return api.ErrForbidden
			}
		} else {
			files[name] = string(data)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	m, err := browserflow.ParseManifest([]byte(files[browserflow.ManifestPath]))
	if err != nil || m.Name != q.Skill.Name ||
		!slices.Equal(m.TargetDomains, q.TargetDomains) || browserflow.VerifyFiles(m, files) != nil {
		return nil, api.ErrForbidden
	}
	for _, domain := range m.TargetDomains {
		if !allowLoopback && replayLoopback(domain) {
			return nil, api.ErrForbidden
		}
	}
	inputs, err := browserflow.ValidateInputs(m, q.Stdin)
	if err != nil {
		return nil, api.ErrInvalid
	}
	return &replayPlan{manifest: m, inputs: inputs}, nil
}

func writeReplaySummary(out io.Writer, r *browserflow.Receipt) {
	// No page text, user inputs, browser diagnostics or trace payload on stdout.
	_ = json.NewEncoder(out).Encode(struct {
		Outcome           string `json:"outcome"`
		Completed         int    `json:"completed_steps"`
		Failed            int    `json:"failed_step,omitempty"`
		LastURL           string `json:"last_url,omitempty"`
		CurrentURL        string `json:"current_url,omitempty"`
		Screenshot        string `json:"screenshot_path,omitempty"`
		Hint              string `json:"dom_hint,omitempty"`
		ActionUnconfirmed bool   `json:"action_unconfirmed,omitempty"`
	}{r.Outcome, r.CompletedSteps, r.FailedStep, r.CurrentURL, r.CurrentURL, r.ScreenshotPath, r.DOMHint, r.ActionUnconfirmed})
}

// The child can request only the next ordinal in the validated manifest. It
// receives a fixed acknowledgement, never input values, browser data or CDP.
type replayProtocol struct {
	ack              io.WriteCloser
	step             func(int) (bool, error)
	total, completed int
	drift            bool
	pending          string
	err              error
}

func (p *replayProtocol) Write(buf []byte) (int, error) {
	for i, c := range buf {
		if p.err != nil || p.drift || p.completed >= p.total || len(p.pending) > 2 || (c != '\n' && (c < '0' || c > '9')) {
			p.err = api.ErrInvalid
			_ = p.ack.Close()
			return i, p.err
		}
		if c != '\n' {
			p.pending += string(c)
			continue
		}
		if p.pending != strconv.Itoa(p.completed+1) {
			p.err = api.ErrInvalid
			_ = p.ack.Close()
			return i, p.err
		}
		p.pending = ""
		ok, err := p.step(p.completed + 1)
		if err != nil {
			p.err = err
			_ = p.ack.Close()
			return i, p.err
		}
		response := "OK\n"
		if !ok {
			p.drift = true
			response = "DRIFT\n"
		} else {
			p.completed++
		}
		if _, err = io.WriteString(p.ack, response); err != nil {
			p.err = err
			_ = p.ack.Close()
			return i, err
		}
	}
	return len(buf), nil
}

type replaySession struct {
	server      *Server
	page        *websocket.Conn
	plan        *replayPlan
	request     ExecRequest
	receipt     *browserflow.Receipt
	journalFull bool
}

func (s *Server) replayWorkflow(ctx context.Context, cmd *exec.Cmd, q ExecRequest, plan *replayPlan) (*browserflow.Receipt, error) {
	start := time.Now()
	unlock, err := s.tabs.lock(ctx, q.SessionID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	page, err := s.tabs.dial(ctx, s.cfg.BrowserURL, q.SessionID)
	if err != nil {
		return nil, err
	}
	defer page.CloseNow()
	ctx, stop, err := s.guardReplay(ctx, q.SessionID, plan.manifest.TargetDomains)
	if err != nil {
		return nil, err
	}
	defer stop()

	// Drop the job lane's normal proxy and language environment. Python is
	// launched with -I -S -B from the immutable skill mount.
	cmd.Env = []string{"LAMP_SESSION_ID=" + q.SessionID, "LAMP_SESSION_DIR=" + cmd.Dir}
	cmd.Stderr = io.Discard
	ack, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	defer ack.Close()
	r := &browserflow.Receipt{OperationID: q.OperationID, Digest: q.Skill.Digest}
	rs := &replaySession{server: s, page: page, plan: plan, request: q, receipt: r}
	p := &replayProtocol{ack: ack, total: len(plan.manifest.Steps), step: func(step int) (bool, error) {
		hint, err := rs.runStep(ctx, step)
		if err != nil {
			return false, err
		}
		if hint != "" {
			r.Outcome, r.FailedStep, r.DOMHint = browserflow.DOMDriftFallback, step, hint
			r.ScreenshotPath = rs.layoutPreview(ctx, cmd.Dir)
			return false, nil
		}
		r.CompletedSteps++
		return true, nil
	}}
	cmd.Stdout = p
	err = runJobProcess(cmd)
	r.DurationMS = time.Since(start).Milliseconds()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if p.err != nil {
		return nil, p.err
	}
	if p.pending != "" || p.completed != r.CompletedSteps || len(r.Trace) != r.CompletedSteps {
		return nil, errBrowser
	}
	if p.drift {
		var exited *exec.ExitError
		if !errors.As(err, &exited) || exited.ExitCode() != browserflow.ExitDOMDrift || r.FailedStep != p.completed+1 {
			return nil, errBrowser
		}
	} else {
		if err != nil || p.completed != p.total {
			return nil, errBrowser
		}
		r.Outcome = browserflow.FastSuccess
	}
	if r.Validate() != nil {
		return nil, errBrowser
	}
	return r, err
}
