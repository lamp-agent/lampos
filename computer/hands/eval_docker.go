package hands

import (
	"context"
	_ "embed"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

// Only this bundled program runs, inside an inspected, networkless container.
// All fixture inputs travel through JSON stdin and never become program text.
//
//go:embed eval_docker_helper.py
var evalHelper string

type evalCommand struct {
	Operation   string                  `json:"op"`
	SessionID   string                  `json:"session_id,omitempty"`
	Files       map[string]string       `json:"files,omitempty"`
	Directories []string                `json:"directories,omitempty"`
	Page        string                  `json:"page,omitempty"`
	App         string                  `json:"app,omitempty"`
	Open        string                  `json:"open,omitempty"`
	Action      *wire.EvalActionRequest `json:"action,omitempty"`
	Probe       *wire.ProbeRequest      `json:"probe,omitempty"`
}

func (d *Docker) evalCommand(ctx context.Context, r Resource, q evalCommand) (wire.ProbeResult, error) {
	if r.Lane != wire.EvalLane {
		return wire.ProbeResult{}, api.ErrForbidden
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return wire.ProbeResult{}, api.ErrInvalid
	}
	res, err := d.execute(ctx, r, raw, 6*wire.MaxEvalFileBytes+1024, "python3", "-I", "-c", evalHelper)
	if err != nil {
		return wire.ProbeResult{}, err
	}
	if res.ExitCode == 2 {
		return wire.ProbeResult{}, api.ErrInvalid
	}
	if res.ExitCode != 0 || res.Truncated {
		return wire.ProbeResult{}, ErrUnavailable
	}
	var out wire.ProbeResult
	if err = json.Unmarshal([]byte(res.Stdout), &out); err != nil {
		return out, ErrUnavailable
	}
	return out, nil
}
func (d *Docker) SetupEvaluation(ctx context.Context, r Resource, q wire.EvalSetupRequest) error {
	if err := validateEvalSetup(q); err != nil {
		return err
	}
	cmd := evalCommand{Operation: "setup", SessionID: q.SessionID, Files: q.Files, Directories: q.Directories, App: q.App, Open: q.Open}
	if q.Page != "" {
		doc, err := staticPage(q.Files[q.Page])
		if err != nil {
			return err
		}
		var b strings.Builder
		doc.render(&b)
		cmd.Page = b.String()
	}
	_, err := d.evalCommand(ctx, r, cmd)
	return err
}
func (d *Docker) ApplyEvaluation(ctx context.Context, r Resource, q wire.EvalActionRequest) error {
	if err := q.Validate(); err != nil {
		return err
	}
	_, err := d.evalCommand(ctx, r, evalCommand{Operation: "action", SessionID: q.SessionID, Action: &q})
	return err
}
func (d *Docker) ProbeEvaluation(ctx context.Context, r Resource, q wire.ProbeRequest) (wire.ProbeResult, error) {
	if err := q.Validate(); err != nil {
		return wire.ProbeResult{}, err
	}
	return d.evalCommand(ctx, r, evalCommand{Operation: "probe", SessionID: q.SessionID, Probe: &q})
}

func (d *Docker) OperateEvaluation(ctx context.Context, r Resource, q wire.DesktopRequest) (json.RawMessage, error) {
	if r.Lane != wire.EvalLane || q.EvalComputerTool() == "" {
		return nil, api.ErrForbidden
	}
	out, err := d.Operate(ctx, r, q)
	return out.Data, err
}
