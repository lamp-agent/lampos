package hands

import (
	"context"
	"io/fs"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const (
	EvalLane              = "evaluation"
	EvalWorkspace         = "/home/lamp/workspace/eval-data"
	ScopeEvalSetup        = "eval:sandbox:setup"
	ScopeEvalClose        = "eval:sandbox:close"
	ScopeEvalProbe        = "eval:sandbox:probe"
	MaxEvalFileBytes      = 64 << 10
	MaxEvalFiles          = 32
	MaxEvalDirectories    = 64
	MaxEvalDirectoryDepth = 16
	MaxEvalBytes          = 256 << 10
)

// EvalToolScope is restricted to an operation on an isolated evaluation desktop.
func EvalToolScope(tool string) string {
	switch tool {
	case "computer_exec", "computer_terminal", "computer_desktop_snapshot", "computer_desktop_action",
		"computer_browser_snapshot", "computer_browser_screenshot", "computer_browser_click", "computer_browser_type",
		"computer_browser_select", "computer_browser_press", "computer_browser_scroll", "computer_browser_hover", "computer_browser_extract":
		return "eval:action:" + tool
	}
	return ""
}

func (q EvalActionRequest) Tool() string {
	switch q.Action {
	case "write_file", "rename_directory":
		return "computer_exec"
	case "click":
		return "computer_browser_click"
	case "type":
		return "computer_browser_type"
	}
	return ""
}

func (q ProbeRequest) CandidateTool() string {
	switch q.Kind {
	case "file_text", "directory_exists":
		return "computer_terminal"
	case "dom_text":
		return "computer_browser_snapshot"
	}
	return ""
}

// EvalIntent is set by each typed client method before requesting a passport.
type EvalIntent struct {
	Scope, RunID, AgentID string
	AgentVersion          int
}
type evalIntentKey struct{}

func EvalIntentFrom(ctx context.Context) (EvalIntent, bool) {
	i, ok := ctx.Value(evalIntentKey{}).(EvalIntent)
	return i, ok
}

func withEvalIntent(ctx context.Context, scope, run, agent string, version int) context.Context {
	return context.WithValue(ctx, evalIntentKey{}, EvalIntent{Scope: scope, RunID: run, AgentID: agent, AgentVersion: version})
}

type EvalSetupRequest struct {
	SWE          *SWERef           `json:"swe,omitempty"`
	AgentID      string            `json:"agent_id"`
	AgentVersion int               `json:"agent_version"`
	SessionID    string            `json:"session_id"`
	RunID        string            `json:"run_id"`
	Files        map[string]string `json:"files,omitempty"`
	Directories  []string          `json:"directories,omitempty"`
	Page         string            `json:"page,omitempty"`
	App          string            `json:"app,omitempty"`
	Open         string            `json:"open,omitempty"`
}

type EvalActionRequest struct {
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
	SessionID    string `json:"session_id"`
	RunID        string `json:"run_id"`
	Action       string `json:"action"`
	Path         string `json:"path,omitempty"`
	Destination  string `json:"destination,omitempty"`
	Text         string `json:"text,omitempty"`
	Selector     string `json:"selector,omitempty"`
}

type ProbeRequest struct {
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
	SessionID    string `json:"session_id"`
	RunID        string `json:"run_id"`
	Kind         string `json:"kind"`
	Path         string `json:"path,omitempty"`
	Selector     string `json:"selector,omitempty"`
}

// ExitCode is the read-only predicate's status (0 present, 1 absent).
type ProbeResult struct {
	Exists   bool   `json:"exists"`
	Value    string `json:"value,omitempty"`
	ExitCode int    `json:"exit_code"`
}

var evalSelector = regexp.MustCompile(`^[#.]?[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)

func ValidEvalPath(p string) bool {
	return p != "." && len(p) <= 240 && fs.ValidPath(p) && !strings.ContainsAny(p, "\\:\x00\r\n") && !strings.ContainsFunc(p, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

func ValidEvalDirectory(p string) bool {
	return ValidEvalPath(p) && strings.Count(p, "/") < MaxEvalDirectoryDepth
}

func (q ProbeRequest) Validate() error {
	switch q.Kind {
	case "directory_exists":
		if ValidEvalDirectory(q.Path) && q.Selector == "" {
			return nil
		}
	case "file_exists", "file_sha256", "file_text", "command_exit":
		if ValidEvalPath(q.Path) && q.Selector == "" {
			return nil
		}
	case "dom_exists", "dom_text":
		if q.Path == "" && evalSelector.MatchString(q.Selector) {
			return nil
		}
	}
	return api.ErrInvalid
}

func (q EvalActionRequest) Validate() error {
	if len(q.Text) > MaxEvalFileBytes || !utf8.ValidString(q.Text) {
		return api.ErrInvalid
	}
	switch q.Action {
	case "write_file":
		if ValidEvalPath(q.Path) && strings.Count(q.Path, "/") <= MaxEvalDirectoryDepth && q.Selector == "" && q.Destination == "" {
			return nil
		}
	case "rename_directory":
		if ValidEvalDirectory(q.Path) && ValidEvalDirectory(q.Destination) && q.Path != q.Destination && !strings.HasPrefix(q.Destination, q.Path+"/") && q.Text == "" && q.Selector == "" {
			return nil
		}
	case "click", "type":
		if q.Path == "" && q.Destination == "" && evalSelector.MatchString(q.Selector) && (q.Action != "click" || q.Text == "") {
			return nil
		}
	}
	return api.ErrInvalid
}

func (c *Client) SetupEval(ctx context.Context, owner api.Scope, q EvalSetupRequest) error {
	ctx = withEvalIntent(ctx, ScopeEvalSetup, q.RunID, q.AgentID, q.AgentVersion)
	return c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/setup", q, &struct{}{})
}
func (c *Client) EvalAction(ctx context.Context, owner api.Scope, q EvalActionRequest) error {
	ctx = withEvalIntent(ctx, EvalToolScope(q.Tool()), q.RunID, q.AgentID, q.AgentVersion)
	return c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/action", q, &struct{}{})
}
func (c *Client) CandidateProbe(ctx context.Context, owner api.Scope, q ProbeRequest) (ProbeResult, error) {
	var out ProbeResult
	scope := EvalToolScope(q.CandidateTool())
	if scope == "" {
		return out, api.ErrForbidden
	}
	ctx = withEvalIntent(ctx, scope, q.RunID, q.AgentID, q.AgentVersion)
	err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/read", q, &out)
	return out, err
}
func (c *Client) Probe(ctx context.Context, owner api.Scope, q ProbeRequest) (ProbeResult, error) {
	ctx = withEvalIntent(ctx, ScopeEvalProbe, q.RunID, q.AgentID, q.AgentVersion)
	var out ProbeResult
	err := c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/probe", q, &out)
	return out, err
}

type EvalCloseRequest struct {
	AgentID      string `json:"agent_id"`
	AgentVersion int    `json:"agent_version"`
	SessionID    string `json:"session_id"`
	RunID        string `json:"run_id"`
}

func (c *Client) CloseEval(ctx context.Context, owner api.Scope, sessionID, runID string) error {
	return c.CloseEvalTarget(ctx, owner, EvalCloseRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: sessionID, RunID: runID})
}

func (c *Client) CloseEvalTarget(ctx context.Context, owner api.Scope, q EvalCloseRequest) error {
	ctx = withEvalIntent(ctx, ScopeEvalClose, q.RunID, q.AgentID, q.AgentVersion)
	return c.callScoped(ctx, owner, q.SessionID, "v1/hands/eval/close", q, &struct{}{})
}
