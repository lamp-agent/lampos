package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

// RunDesktop sets up an isolated workspace only after the harness has resolved
// the selected blueprint and the actual session's grants.
func (d *NativeEvalDriver) RunDesktop(ctx context.Context, req eval.EpisodeRequest, instruction string, directories []string, prepare eval.PrepareDesktop) (eval.EpisodeResult, error) {
	if d.Options.SelectedAgent() == nil || d.Options.CheckAgent() == nil || prepare == nil || strings.TrimSpace(instruction) == "" {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	if !d.Options.HasModel() {
		return eval.EpisodeResult{}, errors.New("OSWorld agent requires a configured model or desktop chat fixture")
	}
	e, err := d.episode(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	facility := evalDesktopToolNames()
	ops := newEvalDesktopTools(e.Session, nil, facility)
	if err = e.Open(ctx, nil, func(cfg *engine.Config) {
		cfg.Primary.ToolNames = facility
		cfg.Primary.SkillNames = []string{}
		cfg.Primary.ComputerAccess = true
		cfg.ActiveToolThreshold = len(facility)
		cfg.Tools = ops
	}); err != nil {
		return eval.EpisodeResult{}, err
	}
	// Until workspace preparation succeeds, collect no candidate result.
	defer e.Harness.Close()
	spec, err := e.Harness.ResolveExecutionSpec(ctx, e.Session, e.Overrides)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	if !spec.ComputerAccess || spec.SandboxPolicy != registry.PersonalComputer {
		return eval.EpisodeResult{}, fmt.Errorf("%w: OSWorld requires the agent's PERSONAL_COMPUTER policy", api.ErrUnauthorizedForAgent)
	}
	var grants []string
	for _, name := range facility {
		if slices.Contains(spec.ToolNames, name) {
			grants = append(grants, name)
		}
	}
	if len(grants) == 0 {
		return eval.EpisodeResult{}, fmt.Errorf("%w: agent has no OSWorld desktop tool grants", api.ErrUnauthorizedForAgent)
	}
	target := eval.AgentTarget{AgentID: spec.AgentID, AgentVersion: spec.AgentVersion}
	if target != req.AgentTarget {
		return eval.EpisodeResult{}, api.ErrConflict
	}
	bind := eval.DesktopBinding{DotID: e.Session.DotID, Owner: e.Owner, SessionID: e.Session.ID, RunID: newUUID(), AgentTarget: target, Tools: grants}
	bind.CheckCurrent = d.Options.CheckAgent()
	if err = bind.CheckCurrent(ctx); err != nil {
		return eval.EpisodeResult{}, err
	}
	w, err := prepare(ctx, bind)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	if w == nil {
		return eval.EpisodeResult{}, errors.New("OSWorld workspace was not prepared")
	}
	ops.workspace, ops.grants, ops.checkCurrent = w, slices.Clone(grants), bind.CheckCurrent
	e.DurableRunID = bind.RunID
	ops.onExecuted = func(call providers.ToolCall) {
		e.Observe(eval.ToolExecutedEvent, eval.ToolObservation{Step: e.CurrentStep(), Name: call.Name, CallID: call.ID})
	}
	prompt, err := json.Marshal(eval.DesktopTask{Instruction: instruction, Directories: directories, Workspace: hands.EvalWorkspace})
	if err == nil {
		err = e.Turn(ctx, string(prompt))
	}
	if err == nil {
		err = bind.CheckCurrent(ctx)
	}
	result, collectErr := e.Result()
	return result, errors.Join(err, collectErr)
}
