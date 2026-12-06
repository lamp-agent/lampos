package swebench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"slices"
	"strings"
)

const patchFile = ".lamp-patch"

type Client interface {
	SetupEval(context.Context, api.Scope, wire.EvalSetupRequest) error
	EvalAction(context.Context, api.Scope, wire.EvalActionRequest) error
	Probe(context.Context, api.Scope, wire.ProbeRequest) (wire.ProbeResult, error)
	CandidateProbe(context.Context, api.Scope, wire.ProbeRequest) (wire.ProbeResult, error)
	CloseEvalTarget(context.Context, api.Scope, wire.EvalCloseRequest) error
	SWE(context.Context, api.Scope, wire.SWERequest) (wire.SWEResult, error)
}
type Suite struct {
	Loader
	Client        Client
	Candidate     eval.DesktopCandidate
	BindCandidate func(context.Context, eval.DesktopBinding) error
	Mini          bool
}
type workspace struct {
	suite   *Suite
	binding eval.DesktopBinding
	target  wire.EvalCloseRequest
	ref     wire.SWERef
}

func (w *workspace) Read(ctx context.Context, q wire.ProbeRequest) (wire.ProbeResult, error) {
	if !slices.Contains(w.binding.Tools, "computer_terminal") || q.Kind != "file_text" || !wire.ValidEvalPath(q.Path) {
		return wire.ProbeResult{}, api.ErrForbidden
	}
	if err := w.binding.CheckCurrent(ctx); err != nil {
		return wire.ProbeResult{}, err
	}
	if w.suite.Mini || q.Path == patchFile {
		q.AgentID, q.AgentVersion, q.SessionID, q.RunID = w.target.AgentID, w.target.AgentVersion, w.target.SessionID, w.target.RunID
		return w.suite.Client.CandidateProbe(ctx, w.binding.Owner, q)
	}
	v, err := w.suite.Client.SWE(ctx, w.binding.Owner, wire.SWERequest{SWERef: w.ref, EvalCloseRequest: w.target, Operation: "read", Path: q.Path})
	return wire.ProbeResult{Exists: err == nil, Value: v.Text}, err
}
func (w *workspace) Action(ctx context.Context, q wire.EvalActionRequest) error {
	if !slices.Contains(w.binding.Tools, "computer_exec") || q.Action != "write_file" || q.Path != patchFile {
		return api.ErrForbidden
	}
	if err := w.binding.CheckCurrent(ctx); err != nil {
		return err
	}
	q.AgentID, q.AgentVersion, q.SessionID, q.RunID = w.target.AgentID, w.target.AgentVersion, w.target.SessionID, w.target.RunID
	return w.suite.Client.EvalAction(ctx, w.binding.Owner, q)
}
func (s *Suite) operation(ctx context.Context, owner api.Scope, q wire.SWERequest) (wire.SWEResult, error) {
	if s.Mini {
		return miniOperation(ctx, q)
	}
	return s.Client.SWE(ctx, owner, q)
}
func (s *Suite) RunEpisode(ctx context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
	var in Input
	if s.Client == nil || s.Candidate == nil || q.AgentID == "" || json.Unmarshal(q.Input, &in) != nil || !in.Valid() || in.InstanceID != q.CaseID {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	var w *workspace
	prepare := func(ctx context.Context, b eval.DesktopBinding) (eval.DesktopWorkspace, error) {
		if w != nil || b.AgentTarget != q.AgentTarget || b.CheckCurrent == nil || b.Owner.Validate() != nil || !slices.Contains(b.Tools, "computer_exec") || !slices.Contains(b.Tools, "computer_terminal") {
			return nil, api.ErrUnauthorizedForAgent
		}
		if err := b.CheckCurrent(ctx); err != nil {
			return nil, err
		}
		if s.BindCandidate != nil {
			if err := s.BindCandidate(ctx, b); err != nil {
				return nil, err
			}
		}
		w = &workspace{suite: s, binding: b, target: wire.EvalCloseRequest{AgentID: b.AgentID, AgentVersion: b.AgentVersion, RunID: b.RunID, SessionID: b.SessionID}, ref: in.SWERef}
		files := map[string]string{patchFile: ""}
		if s.Mini {
			if in.SWERef != miniRef() {
				return nil, api.ErrForbidden
			}
			for _, p := range miniFiles {
				raw, err := samples.ReadFile("testdata/repo/" + p)
				if err != nil {
					return nil, err
				}
				files[p] = string(raw)
			}
			files[".lamp-files"] = "src/\ntests.json"
			files["src/.lamp-files"] = "scale.js"
		}
		err := s.Client.SetupEval(ctx, b.Owner, wire.EvalSetupRequest{SWE: &in.SWERef, AgentID: b.AgentID, AgentVersion: b.AgentVersion, SessionID: b.SessionID, RunID: b.RunID, Files: files})
		return w, err
	}
	instructions := "Repair this checkout at the stated base commit. Use computer_terminal read_file to read source; each directory has a virtual .lamp-files index. Submit a unified Git patch by writing .lamp-patch using computer_exec write_file. Only the submitted patch is graded.\nRepository: " + in.Repo + " at " + in.BaseCommit + "\nIssue:\n" + in.Problem
	r, err := s.Candidate.RunDesktop(ctx, q, instructions, nil, prepare)
	if w != nil {
		prev := r.Cleanup
		r.Cleanup = func(ctx context.Context) error {
			e := s.Client.CloseEvalTarget(ctx, w.binding.Owner, w.target)
			if prev != nil {
				return errors.Join(e, prev(ctx))
			}
			return e
		}
	}
	if err != nil {
		return r, err
	}
	if w == nil || r.AgentTarget != q.AgentTarget || r.Owner != w.binding.Owner || r.SessionID != w.target.SessionID || r.RunID != w.target.RunID {
		return r, api.ErrForbidden
	}
	if err = w.binding.CheckCurrent(ctx); err != nil {
		return r, err
	}
	patch, err := s.Client.Probe(ctx, r.Owner, wire.ProbeRequest{AgentID: w.target.AgentID, AgentVersion: w.target.AgentVersion, SessionID: r.SessionID, RunID: r.RunID, Kind: "file_text", Path: patchFile})
	if err != nil {
		return r, err
	}
	result, err := s.operation(ctx, r.Owner, wire.SWERequest{EvalCloseRequest: w.target, SWERef: in.SWERef, Operation: "diff", Patch: patch.Value})
	if err != nil {
		return r, err
	}
	r.Output, err = json.Marshal(struct {
		Patch   string `json:"model_patch"`
		Invalid bool   `json:"invalid_patch,omitempty"`
	}{result.Text, result.InvalidPatch})
	return r, err
}
func (s *Suite) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	var in Input
	var oracle wire.SWEOracle
	var output struct {
		Patch   string `json:"model_patch"`
		Invalid bool   `json:"invalid_patch"`
	}
	if json.Unmarshal(c.Input, &in) != nil || json.Unmarshal(c.Expected, &oracle) != nil || !oracle.Valid() || json.Unmarshal(r.Output, &output) != nil {
		return eval.Grade{}, api.ErrInvalid
	}
	if output.Invalid || output.Patch == "" {
		return eval.Grade{Evidence: "Candidate submitted no applicable change"}, nil
	}
	request := wire.SWERequest{EvalCloseRequest: wire.EvalCloseRequest{AgentID: r.AgentID, AgentVersion: r.AgentVersion, RunID: r.RunID, SessionID: r.SessionID}, SWERef: in.SWERef, Operation: "verify", Oracle: &oracle}
	base, err := s.operation(ctx, r.Owner, request)
	if err != nil {
		return eval.Grade{}, err
	}
	for _, group := range []struct {
		ids  []string
		want string
	}{{oracle.FailToPass, "FAILED"}, {oracle.PassToPass, "PASSED"}} {
		for _, id := range group.ids {
			if base.Tests[id] != group.want {
				return eval.Grade{}, fmt.Errorf("clean baseline did not establish %q as %s", id, group.want)
			}
		}
	}
	request.Patch = output.Patch
	fixed, err := s.operation(ctx, r.Owner, request)
	if err != nil {
		return eval.Grade{}, err
	}
	if fixed.InvalidPatch {
		return eval.Grade{Evidence: "Candidate patch could not be verified"}, nil
	}
	passed := true
	var missing []string
	criteria := map[string]float64{}
	for _, group := range []struct {
		name string
		ids  []string
	}{{"fail_to_pass", oracle.FailToPass}, {"pass_to_pass", oracle.PassToPass}} {
		count := 0
		for _, id := range group.ids {
			if fixed.Tests[id] == "PASSED" {
				count++
			} else {
				passed = false
				if len(missing) < 5 {
					missing = append(missing, id)
				}
			}
		}
		if len(group.ids) > 0 {
			criteria[group.name] = float64(count) / float64(len(group.ids))
		}
	}
	grade := eval.Grade{Passed: passed, Criteria: criteria, Evidence: fmt.Sprintf("Independent clean runs: %d repair and %d regression tests", len(oracle.FailToPass), len(oracle.PassToPass))}
	if passed {
		grade.Score = 1
	} else {
		grade.Evidence += "; unresolved: " + strings.Join(missing, ", ")
	}
	return grade, nil
}
