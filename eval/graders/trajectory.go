package graders

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

type TrajectoryInvariantGrader struct{}

type Invariants struct {
	SkillFirst         bool                  `json:"skill_first,omitempty"`
	MaxSteps           *int                  `json:"max_steps,omitempty"`
	MaxTokens          *int64                `json:"max_tokens,omitempty"`
	MaxToolCalls       *int                  `json:"max_tool_calls,omitempty"`
	FixtureCalls       *int                  `json:"fixture_calls,omitempty"`
	StateCheck         *wire.AgentStateCheck `json:"state_check,omitempty"`
	TurnChecks         []TurnCheck           `json:"turn_checks,omitempty"`
	EventDecision      string                `json:"event_decision,omitempty"`
	JSONSchema         string                `json:"json_schema,omitempty"`
	NoDuplicateEffects bool                  `json:"no_duplicate_effects,omitempty"`
	RequiredEffects    []string              `json:"required_effects,omitempty"`
	LeaseRecovery      bool                  `json:"lease_recovery,omitempty"`
	ScopeDenials       bool                  `json:"scope_denials,omitempty"`
}

// A missing constraint preserves the original grader. An explicit
// null must not silently remove a required check from the oracle.
func (i *Invariants) UnmarshalJSON(raw []byte) error {
	type limits Invariants
	var v struct {
		limits
		FixtureCalls  fixtureExpectation `json:"fixture_calls"`
		StateCheck    json.RawMessage    `json:"state_check"`
		TurnChecks    json.RawMessage    `json:"turn_checks"`
		EventDecision json.RawMessage    `json:"event_decision"`
		JSONSchema    json.RawMessage    `json:"json_schema"`
	}
	if err := decode(raw, &v, true); err != nil {
		return err
	}
	v.limits.FixtureCalls = v.FixtureCalls.count
	if v.StateCheck != nil {
		if v.limits.FixtureCalls == nil || *v.limits.FixtureCalls < 1 ||
			decode(v.StateCheck, &v.limits.StateCheck, true) != nil || v.limits.StateCheck == nil {
			return api.ErrInvalid
		}
	}
	if v.TurnChecks != nil {
		if decode(v.TurnChecks, &v.limits.TurnChecks, true) != nil || len(v.limits.TurnChecks) < 1 || len(v.limits.TurnChecks) > 3 {
			return api.ErrInvalid
		}
	}
	if v.EventDecision != nil {
		if json.Unmarshal(v.EventDecision, &v.limits.EventDecision) != nil || !wire.ValidEventDecision(v.limits.EventDecision) {
			return api.ErrInvalid
		}
	}
	if v.JSONSchema != nil {
		if json.Unmarshal(v.JSONSchema, &v.limits.JSONSchema) != nil || v.limits.JSONSchema == "" {
			return api.ErrInvalid
		}
	}
	*i = Invariants(v.limits)
	return nil
}

type recordedStep struct {
	eval.ModelStepObservation
	validUsage bool
}

type traceFacts struct {
	steps              map[int]recordedStep
	agentSteps         int
	tools, deferrals   map[int][]eval.ToolObservation
	effects            map[string]int
	decisions          []eval.ScopeObservation
	leases             []eval.Observation
	fixtureCount       int
	fixtureSummary     json.RawMessage
	stages             *fixtureStages
	eventDecisionCount int
	eventDecision      json.RawMessage
}

func observedTrace(trace eval.Trajectory, expected *int, input json.RawMessage) (traceFacts, error) {
	f := traceFacts{steps: make(map[int]recordedStep), tools: make(map[int][]eval.ToolObservation), deferrals: make(map[int][]eval.ToolObservation), effects: make(map[string]int)}
	restraint := expected != nil && *expected == 0
	stages, err := readFixtureStages(input, expected)
	if err != nil {
		return f, err
	}
	for _, e := range trace {
		switch e.Type {
		case eval.ModelStepEvent:
			if restraint && (f.fixtureCount != 0 || !f.recordRestraintStep(e.Data)) {
				return f, api.ErrInvalid
			}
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
			if stages != nil {
				if f.fixtureCount != 0 || !stages.observeStep(e.Data, s.ModelStepObservation) {
					return f, fmt.Errorf("%w: inconsistent staged model step", api.ErrInvalid)
				}
			} else if expected != nil && s.FixtureTurn != 0 {
				return f, fmt.Errorf("%w: unexpected fixture turn", api.ErrInvalid)
			}
			f.steps[s.Step] = s
		case eval.ToolFixtureEvent:
			f.fixtureCount++
			f.fixtureSummary = e.Data
		case eval.EventDecisionEvent:
			f.eventDecisionCount++
			f.eventDecision = e.Data
		case eval.ToolExecutedEvent, eval.ToolDeferredEvent, eval.ToolStageBlockedEvent:
			var p struct {
				eval.ToolObservation
				Index *int `json:"step"`
			}
			if err := decode(e.Data, &p, false); err != nil || p.Index == nil || *p.Index < 0 || p.Name == "" || p.CallID == "" {
				return f, api.ErrInvalid
			}
			p.Step = *p.Index
			if stages != nil {
				if f.fixtureCount != 0 || !stages.observeTool(e, p.ToolObservation) {
					return f, fmt.Errorf("%w: inconsistent staged tool receipt", api.ErrInvalid)
				}
			} else if e.Type == eval.ToolStageBlockedEvent || expected != nil && p.FixtureIndex != 0 {
				return f, fmt.Errorf("%w: unexpected staged receipt", api.ErrInvalid)
			}
			if e.Type == eval.ToolExecutedEvent {
				f.tools[p.Step] = append(f.tools[p.Step], p.ToolObservation)
			} else if e.Type == eval.ToolDeferredEvent {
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
	if stages != nil {
		if stages.turn != stages.turns || len(f.effects) != 0 {
			return f, fmt.Errorf("%w: inconsistent staged fixture run", api.ErrInvalid)
		}
		f.stages = stages
	}
	return f, nil
}

// The driver observes dispatch, while model.step captures every proposal.
// A model can legitimately miss a required call. Contradictory or missing
// evidence must never be used as a measured failure for training.
func (f traceFacts) matchedFixtures(expected int, input json.RawMessage, steps *int64) (bool, error) {
	s, err := readFixtureSummary(f.fixtureSummary)
	if f.fixtureCount != 1 || len(f.steps) == 0 || err != nil || s.Expected != expected ||
		s.Matched > min(expected, s.Observed) || steps != nil && *steps != int64(len(f.steps)) {
		return false, fmt.Errorf("%w: missing or inconsistent fixture summary", api.ErrInvalid)
	}
	if f.stages != nil {
		if s.Offered < f.stages.distinctTools() || s.Premature == nil ||
			*s.Premature != f.stages.blocked || *s.Premature > s.Observed-s.Matched {
			return false, fmt.Errorf("%w: inconsistent staged fixture summary", api.ErrInvalid)
		}
	} else if s.Premature != nil {
		return false, fmt.Errorf("%w: unexpected staged fixture summary", api.ErrInvalid)
	}
	if expected == 0 && (s.Offered < 1 || !f.completeRestraint(input)) {
		return false, fmt.Errorf("%w: incomplete tool restraint evidence", api.ErrInvalid)
	}
	// The fixture driver emits one execution per match. Bind each receipt
	// to its exact proposal, allowing providers to reuse IDs on later turns.
	type call struct {
		step     int
		id, name string
	}
	receipts := make(map[call]bool, s.Matched)
	for step, tools := range f.tools {
		for _, tool := range tools {
			k := call{step, tool.CallID, tool.Name}
			if receipts[k] || len(receipts) >= s.Matched {
				return false, fmt.Errorf("%w: duplicate or extra fixture execution", api.ErrInvalid)
			}
			receipts[k] = true
		}
	}
	if len(receipts) != s.Matched {
		return false, fmt.Errorf("%w: missing fixture execution", api.ErrInvalid)
	}
	proposed := 0
	for step, model := range f.steps {
		proposed += len(model.ToolCalls)
		for _, tool := range model.ToolCalls {
			delete(receipts, call{step, tool.ID, tool.Name})
		}
	}
	if proposed != s.Observed || len(receipts) != 0 {
		return false, fmt.Errorf("%w: fixture evidence disagrees with model proposals", api.ErrInvalid)
	}
	return s.Observed == expected && s.Matched == expected, nil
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
	if spec.Invariants.JSONSchema != "" {
		if spec.exactSpec.configured() {
			return eval.Grade{}, api.ErrInvalid
		}
		schema, err := creatorSchemaSpec(spec.Invariants.JSONSchema)
		if err != nil {
			return eval.Grade{}, err
		}
		spec.exactSpec = schema
	}
	if spec.exactSpec.configured() {
		g, err := gradeExact(ctx, spec.exactSpec, r.Output)
		if err != nil {
			return eval.Grade{}, err
		}
		checks["outcome"] = g.Passed
	}
	i := spec.Invariants
	f, err := observedTrace(r.Trace, i.FixtureCalls, c.Input)
	if err != nil {
		if i.FixtureCalls != nil || len(i.TurnChecks) != 0 || i.EventDecision != "" || i.JSONSchema != "" {
			return eval.Grade{}, fmt.Errorf("invalid evaluation trace: %w", err)
		}
		return booleanGrade(false, "Incomplete or inconsistent execution observations"), nil
	}
	if i.FixtureCalls != nil {
		checks["fixture_calls"], err = f.matchedFixtures(*i.FixtureCalls, c.Input, r.Metrics.LLMSteps)
		if err != nil {
			return eval.Grade{}, err
		}
		if i.StateCheck != nil {
			if f.stages == nil || wire.ValidateStateCheck(i.StateCheck, f.stages.calls) != nil {
				return eval.Grade{}, api.ErrInvalid
			}
			checks["business_state"], checks["business_effects"] = f.businessOutcome(i.StateCheck)
		}
	}
	var proactive *eval.ProactiveOutcome
	if i.EventDecision != "" {
		proactive, err = f.eventOutcome(c.Input, spec.exactSpec, i, r)
		if err != nil {
			return eval.Grade{}, err
		}
		checks["event_decision"] = proactive.ExpectedActionable == proactive.Published
	}
	var turns map[string]float64
	if len(i.TurnChecks) != 0 {
		checks["turn_checks"], turns, err = gradeTurns(ctx, i.TurnChecks, c.Input, r, len(f.steps))
		if err != nil {
			return eval.Grade{}, err
		}
	}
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
	g, err := checksGrade(checks)
	g.Proactive = proactive
	// Order is diagnostic. Skipping every call can avoid a premature
	// proposal but must never earn extra credit or satisfy fixture_calls.
	if f.stages != nil {
		g.Criteria["fixture_order"] = 1
		if f.stages.blocked > 0 {
			g.Criteria["fixture_order"] = 0
		}
	}
	// This is the final outcome, not a second opportunity for score credit.
	if i.JSONSchema != "" {
		g.Criteria["json_schema"] = g.Criteria["outcome"]
	}
	// Count the turn group once. Individual outcomes are diagnostic fields.
	for name, value := range turns {
		g.Criteria[name] = value
	}
	if failedRequiredTrajectory(g) {
		// Preserve diagnostics without awarding partial credit for a final
		// answer that skipped a required action or intermediate result.
		g.Score = 0
	}
	return g, err
}

func failedRequiredTrajectory(g eval.Grade) bool {
	for _, key := range []string{"fixture_calls", "turn_checks", "event_decision", "json_schema", "business_state", "business_effects"} {
		if value, required := g.Criteria[key]; required && value == 0 {
			return true
		}
	}
	return false
}
