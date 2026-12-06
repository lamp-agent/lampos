package runner

import (
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/eval"
)

type trialKey struct {
	caseID  string
	ordinal int
}

// RecomputeMetrics calculates every report projection from the trial receipts.
// Importers and regression gates use the same path as an executing runner.
func RecomputeMetrics(r *eval.RunResult) error {
	if r == nil || r.K < 1 || r.K > MaxTrials || !r.AgentTarget.Valid() {
		return errors.New("invalid matrix identity or trial count")
	}
	controls := make(map[string][]int)
	totalTrials := 0
	target, hasTarget := r.AgentTarget, r.AgentID != ""
	for i := range r.Variants {
		v := &r.Variants[i]
		if len(v.Trials) > MaxTrials-totalTrials {
			return errors.New("evaluation exceeds maximum trial count")
		}
		totalTrials += len(v.Trials)
		byTrack := make(map[string][]eval.TrialResult)
		for _, t := range v.Trials {
			if !t.Episode.AgentTarget.Valid() {
				return errors.New("invalid episode agent")
			}
			if t.Status != eval.TrialError {
				// A standalone driver can report the blueprint it actually used.
				// Every scored receipt must identify the same revision, including
				// the empty identity used by agent-independent suite fixtures.
				if hasTarget && target != t.Episode.AgentTarget {
					return errors.New("trial agent differs from matrix target")
				}
				target, hasTarget = t.Episode.AgentTarget, true
			}
			if t.Category != "" {
				byTrack[t.Category] = append(byTrack[t.Category], t)
			}
		}
		var err error
		v.Metrics, err = Aggregate(v.Trials, r.K)
		if err != nil {
			return err
		}
		v.Tracks = nil
		if len(byTrack) > 0 {
			v.Tracks = make(map[string]eval.AggregateMetrics, len(byTrack))
			for track, trials := range byTrack {
				m, err := Aggregate(trials, r.K)
				if err != nil {
					return err
				}
				v.Tracks[track] = m
			}
		}
		if off := v.Variant.CodeModeEnabled; off != nil && !*off {
			key := ablationKey(v.Variant)
			controls[key] = append(controls[key], i)
		}
	}
	r.AgentTarget = target
	for i := range r.Variants {
		v := &r.Variants[i]
		if mode := v.Variant.CodeModeEnabled; mode != nil && !*mode {
			continue
		}
		match := controls[ablationKey(v.Variant)]
		if len(match) == 1 {
			measureTurnReduction(v, &r.Variants[match[0]])
		}
	}
	return nil
}

// Model and every other override must match. Multiple matching controls are
// ambiguous, so the report leaves the reduction unmeasured.
func ablationKey(v eval.Variant) string {
	v.Name = ""
	v.CodeModeEnabled = nil
	b, _ := json.Marshal(v)
	return string(b)
}

type pairedSteps struct {
	off, on intSum
}

func (p pairedSteps) apply(m *eval.AggregateMetrics) {
	m.Observed["codemode_pairs"] = p.off.n
	if p.off.total > 0 {
		pct := 100 * (float64(p.off.total) - float64(p.on.total)) / float64(p.off.total)
		m.CodeModeTurnReductionPct = &pct
	}
}

func measureTurnReduction(on, off *eval.VariantResult) {
	index := make(map[trialKey]eval.TrialResult, len(off.Trials))
	for _, t := range off.Trials {
		index[trialKey{t.CaseID, t.Trial}] = t
	}
	perTrack := make(map[string]pairedSteps)
	var all pairedSteps
	for _, t := range on.Trials {
		control, found := index[trialKey{t.CaseID, t.Trial}]
		current, baseline := t.Episode.Metrics, control.Episode.Metrics
		if !found || t.Status != eval.TrialPassed || control.Status != eval.TrialPassed || t.Category != control.Category ||
			t.Episode.AgentTarget != control.Episode.AgentTarget || t.Episode.Model != control.Episode.Model ||
			current.LLMSteps == nil || baseline.LLMSteps == nil || current.CodeModeEnabled == nil || !*current.CodeModeEnabled ||
			baseline.CodeModeEnabled == nil || *baseline.CodeModeEnabled {
			continue
		}
		// Each sum is a subset of its already overflow-checked variant.
		all.on.add(current.LLMSteps)
		all.off.add(baseline.LLMSteps)
		p := perTrack[t.Category]
		p.on.add(current.LLMSteps)
		p.off.add(baseline.LLMSteps)
		perTrack[t.Category] = p
	}
	all.apply(&on.Metrics)
	for track, m := range on.Tracks {
		perTrack[track].apply(&m)
		on.Tracks[track] = m
	}
}
