package eval

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

// DesktopBinding is allocated by the harness for one authorized trial. Tools
// are the effective grants on the selected session, including narrower limits.
type DesktopBinding struct {
	AgentTarget
	Owner                   api.Scope
	DotID, SessionID, RunID string
	Tools                   []string
	CheckCurrent            func(context.Context) error
}

type DesktopWorkspace interface {
	Action(context.Context, hands.EvalActionRequest) error
	Read(context.Context, hands.ProbeRequest) (hands.ProbeResult, error)
}

// DesktopComputerWorkspace exposes the regular GUI operations on a prepared
// trial. The isolation marker comes from the trusted workspace adapter.
type DesktopComputerWorkspace interface {
	DesktopWorkspace
	Computer(context.Context, hands.DesktopRequest) (json.RawMessage, error)
	DesktopEgressIsolated() bool
}

// PrepareDesktop binds and sets up the grader's isolated workspace.
type PrepareDesktop func(context.Context, DesktopBinding) (DesktopWorkspace, error)

type DesktopTask struct {
	Instruction string   `json:"instruction"`
	Directories []string `json:"directories,omitempty"`
	Workspace   string   `json:"workspace,omitempty"`
}

type DesktopCandidate interface {
	RunDesktop(ctx context.Context, req EpisodeRequest, instruction string, directories []string, prepare PrepareDesktop) (EpisodeResult, error)
}
