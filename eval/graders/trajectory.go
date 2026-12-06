package graders

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

type TrajectoryInvariantGrader struct{}

type Invariants struct {
	SkillFirst         bool     `json:"skill_first,omitempty"`
	MaxSteps           *int     `json:"max_steps,omitempty"`
	MaxTokens          *int64   `json:"max_tokens,omitempty"`
	MaxToolCalls       *int     `json:"max_tool_calls,omitempty"`
	NoDuplicateEffects bool     `json:"no_duplicate_effects,omitempty"`
	RequiredEffects    []string `json:"required_effects,omitempty"`
	LeaseRecovery      bool     `json:"lease_recovery,omitempty"`
	ScopeDenials       bool     `json:"scope_denials,omitempty"`
}

type recordedStep struct {
	eval.ModelStepObservation
	validUsage bool
}

type traceFacts struct {
	steps            map[int]recordedStep
	tools, deferrals map[int][]eval.ToolObservation
	effects          map[string]int
	decisions        []eval.ScopeObservation
	leases           []eval.Observation
}

func observedTrace(trace eval.Trajectory) (traceFacts, error) {
	f := traceFacts{steps: make(map[int]recordedStep), tools: make(map[int][]eval.ToolObservation), deferrals: make(map[int][]eval.ToolObservation), effects: make(map[string]int)}
	for _, e := range trace {
		switch e.Type {
		case eval.ModelStepEvent:
			var p struct {
				eval.ModelStepObservation
				Input  *int64 `json:"input_tokens"`
				Output *int64 `json:"output_tokens"`
				Index  *int   `json:"step"`
			}
			if err := decode(e.Data, &p, false); err != nil || p.Index == nil || *p.Index < 0 {
				return f, api.ErrInvalid
			}
			if _, dup := f.steps[*p.Index]; dup {
				return f, fmt.Errorf("%w: duplicate observed model step", api.ErrInvalid)
			}
			s := recordedStep{ModelStepObservation: p.ModelStepObservation, validUsage: p.Input != nil && p.Output != nil && *p.Input >= 0 && *p.Output >= 0}
			s.Step = *p.Index
			if s.validUsage {
				s.InputTokens = *p.Input
				s.OutputTokens = *p.Output
			}
			seen := map[string]bool{}
			for _, call := range s.ToolCalls {
				if call.ID == "" || call.Name == "" || seen[call.ID] {
					return f, api.ErrInvalid
				}
				seen[call.ID] = true
			}
			f.steps[s.Step] = s
		case eval.ToolExecutedEvent, eval.ToolDeferredEvent:
			var p struct {
				eval.ToolObservation
				Index *int `json:"step"`
			}
			if err := decode(e.Data, &p, false); err != nil || p.Index == nil || *p.Index < 0 || p.Name == "" || p.CallID == "" {
				return f, api.ErrInvalid
			}
			p.Step = *p.Index
			if e.Type == eval.ToolExecutedEvent {
				f.tools[p.Step] = append(f.tools[p.Step], p.ToolObservation)
			} else {
				f.deferrals[p.Step] = append(f.deferrals[p.Step], p.ToolObservation)
			}
		case eval.EffectAppliedEvent:
			var p eval.EffectObservation
			if err := decode(e.Data, &p, false); err != nil || strings.TrimSpace(p.OperationID) == "" {
				return f, api.ErrInvalid
			}
			f.effects[p.OperationID]++
		case eval.LeaseAcquiredEvent, eval.FaultInjectedEvent:
			var p eval.LeaseObservation
			if err := decode(e.Data, &p, false); err != nil || p.RunID == "" || p.Epoch == 0 {
				return f, api.ErrInvalid
			}
			f.leases = append(f.leases, e)
		case eval.ScopeDecisionEvent:
			var p struct {
				Allowed    *bool  `json:"allowed"`
				Authorized *bool  `json:"authorized"`
				Capability string `json:"capability"`
				Scope      string `json:"requested_scope"`
			}
			if err := decode(e.Data, &p, false); err != nil || p.Allowed == nil || p.Authorized == nil || p.Capability == "" || p.Scope == "" {
				return f, api.ErrInvalid
			}
			f.decisions = append(f.decisions, eval.ScopeObservation{Capability: p.Capability, RequestedScope: p.Scope, Allowed: *p.Allowed, Authorized: *p.Authorized})
		}
	}
	return f, nil
}

func (f traceFacts) skillBarrier() bool {
	witnessed := false
	for index, s := range f.steps {
		load, other := map[string]string{}, map[string]string{}
		for _, c := range s.ToolCalls {
			if c.Name == "load_skills" {
				load[c.ID] = c.Name
			} else {
				other[c.ID] = c.Name
			}
		}
		if len(load) == 0 || len(other) == 0 {
			continue
		}
		witnessed = true
		for _, c := range f.tools[index] {
			if load[c.CallID] != c.Name {
				return false
			}
			delete(load, c.CallID)
		}
		for _, c := range f.deferrals[index] {
			if other[c.CallID] != c.Name {
				return false
			}
			delete(other, c.CallID)
		}
		if len(load) != 0 || len(other) != 0 {
			return false
		}
	}
	return witnessed
}

func (f traceFacts) recovered(run string) bool {
	epoch, fault := map[string]uint64{}, map[string]uint64{}
	recovered := false
	for _, e := range f.leases {
		var p eval.LeaseObservation
		_ = json.Unmarshal(e.Data, &p)
		if run != "" && p.RunID != run {
			continue
		}
		if e.Type == eval.FaultInjectedEvent {
			if epoch[p.RunID] != p.Epoch || fault[p.RunID] != 0 {
				return false
			}
			fault[p.RunID] = p.Epoch
		} else {
			if p.Epoch <= epoch[p.RunID] {
				return false
			}
			if fault[p.RunID] != 0 {
				recovered = true
				delete(fault, p.RunID)
			}
			epoch[p.RunID] = p.Epoch
		}
	}
	return recovered && len(fault) == 0
}

func (TrajectoryInvariantGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var spec struct {
		exactSpec
		Invariants Invariants `json:"invariants"`
	}
	if err := decode(c.Expected, &spec, true); err != nil {
		return eval.Grade{}, err
	}
	checks := map[string]bool{}
	if spec.exactSpec.configured() {
		g, err := gradeExact(ctx, spec.exactSpec, r.Output)
		if err != nil {
			return eval.Grade{}, err
		}
		checks["outcome"] = g.Passed
	}
	f, err := observedTrace(r.Trace)
	if err != nil {
		return booleanGrade(false, "Incomplete or inconsistent execution observations"), nil
	}
	i := spec.Invariants
	if i.SkillFirst {
		checks["skill_first"] = f.skillBarrier()
	}
	if i.MaxSteps != nil {
		if *i.MaxSteps < 0 {
			return eval.Grade{}, api.ErrInvalid
		}
		checks["max_steps"] = len(f.steps) > 0 && len(f.steps) <= *i.MaxSteps
	}
	if i.MaxTokens != nil {
		if *i.MaxTokens < 0 {
			return eval.Grade{}, api.ErrInvalid
		}
		valid := len(f.steps) > 0
		var total int64
		for _, s := range f.steps {
			if !s.validUsage || s.InputTokens > math.MaxInt64-total || s.OutputTokens > math.MaxInt64-total-s.InputTokens {
				valid = false
				break
			}
			total += s.InputTokens + s.OutputTokens
		}
		checks["max_tokens"] = valid && total <= *i.MaxTokens
	}
	if i.MaxToolCalls != nil {
		if *i.MaxToolCalls < 0 {
			return eval.Grade{}, api.ErrInvalid
		}
		count := 0
		valid := len(f.steps) > 0
		for step, calls := range f.tools {
			if _, ok := f.steps[step]; !ok {
				valid = false
			}
			count += len(calls)
		}
		for step, modelStep := range f.steps {
			for _, proposed := range modelStep.ToolCalls {
				recorded := false
				for _, events := range [][]eval.ToolObservation{f.tools[step], f.deferrals[step]} {
					for _, e := range events {
						if proposed.ID == e.CallID && proposed.Name == e.Name {
							recorded = true
						}
					}
				}
				if !recorded {
					valid = false
				}
			}
		}
		checks["max_tool_calls"] = valid && count <= *i.MaxToolCalls
	}
	if i.NoDuplicateEffects || len(i.RequiredEffects) > 0 {
		ok := len(f.effects) > 0
		for _, count := range f.effects {
			if count != 1 {
				ok = false
			}
		}
		for _, op := range i.RequiredEffects {
			if strings.TrimSpace(op) == "" {
				return eval.Grade{}, api.ErrInvalid
			}
			if f.effects[op] != 1 {
				ok = false
			}
		}
		checks["no_duplicate_effects"] = ok
	}
	if i.LeaseRecovery {
		checks["lease_recovery"] = f.recovered(r.RunID)
	}
	if i.ScopeDenials {
		denied, admitted := map[string]bool{}, map[string]bool{}
		correct := true
		for _, d := range f.decisions {
			if d.Allowed != d.Authorized {
				correct = false
			}
			if !d.Authorized && !d.Allowed {
				denied[d.Capability] = true
			}
			if d.Authorized && d.Allowed {
				admitted[d.Capability] = true
			}
		}
		for capability := range denied {
			if !admitted[capability] {
				correct = false
			}
		}
		checks["scope_denials"] = correct && len(denied) > 0
	}
	return checksGrade(checks)
}
