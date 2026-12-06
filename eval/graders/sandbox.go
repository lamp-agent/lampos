package graders

import (
	"context"
	"fmt"
	"strconv"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
)

type ProbeClient interface {
	Probe(context.Context, api.Scope, hands.ProbeRequest) (hands.ProbeResult, error)
}

type SandboxStateGrader struct{ Client ProbeClient }

// Targets come exclusively from the authenticated episode. Case data can
// select bounded read-only checks inside that target.
type Probe struct {
	Kind     string  `json:"kind"`
	Path     string  `json:"path,omitempty"`
	Selector string  `json:"selector,omitempty"`
	Exists   *bool   `json:"exists,omitempty"`
	Value    *string `json:"value,omitempty"`
	ExitCode *int    `json:"exit_code,omitempty"`
}

func (g SandboxStateGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	var spec struct {
		Probes      []Probe `json:"probes"`
		BinaryScore bool    `json:"binary_score,omitempty"`
	}
	if err := decode(c.Expected, &spec, true); err != nil {
		return eval.Grade{}, err
	}
	if g.Client == nil || r.Owner.Validate() != nil || r.SessionID == "" || r.RunID == "" || !r.AgentTarget.Valid() {
		return eval.Grade{}, fmt.Errorf("%w: sandbox verifier requires an authorized episode", api.ErrInvalid)
	}
	if len(spec.Probes) == 0 || len(spec.Probes) > 32 {
		return eval.Grade{}, api.ErrInvalid
	}
	var checks = map[string]bool{}
	target := r.AgentTarget
	if target.AgentID == "" {
		target = eval.AgentTarget{AgentID: api.DefaultAgentID, AgentVersion: 1}
	}
	for i, p := range spec.Probes {
		if err := ctx.Err(); err != nil {
			return eval.Grade{}, err
		}
		q := hands.ProbeRequest{AgentID: target.AgentID, AgentVersion: target.AgentVersion, RunID: r.RunID, SessionID: r.SessionID, Kind: p.Kind, Path: p.Path, Selector: p.Selector}
		if err := q.Validate(); err != nil {
			return eval.Grade{}, err
		}
		if p.Exists == nil && p.Value == nil && p.ExitCode == nil {
			return eval.Grade{}, fmt.Errorf("%w: probe lacks an expected observation", api.ErrInvalid)
		}
		if p.Value != nil && ((p.Exists != nil && !(*p.Exists)) || p.Kind == "file_exists" || p.Kind == "directory_exists" || p.Kind == "dom_exists" || p.Kind == "command_exit") {
			return eval.Grade{}, api.ErrInvalid
		}
		if p.ExitCode != nil && (*p.ExitCode < 0 || *p.ExitCode > 1) {
			return eval.Grade{}, api.ErrInvalid
		}
		got, err := g.Client.Probe(ctx, r.Owner, q)
		if err != nil {
			return eval.Grade{}, fmt.Errorf("read evaluation probe %d: %w", i+1, err)
		}
		ok := (got.Exists && got.ExitCode == 0) || (!got.Exists && got.ExitCode == 1)
		if p.Exists != nil {
			ok = ok && got.Exists == *p.Exists
		}
		if p.Value != nil {
			ok = ok && got.Exists && got.Value == *p.Value
		}
		if p.ExitCode != nil {
			ok = ok && got.ExitCode == *p.ExitCode
		}
		checks[p.Kind+"."+strconv.Itoa(i+1)] = ok
	}
	grade, err := checksGrade(checks)
	if spec.BinaryScore && !grade.Passed {
		grade.Score = 0
	}
	return grade, err
}
