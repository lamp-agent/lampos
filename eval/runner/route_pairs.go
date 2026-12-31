package runner

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"

	"github.com/lamp-agent/lampos/eval"
)

// A category is a set of complete cases. Neither a failed repetition nor a
// slower sample may be moved to a different category to improve its scores.
type routingCase struct {
	category                    string
	base, next, faster, cheaper int
}

func (e *RouteEvidence) pair(left, right eval.VariantResult, q RouteSelection, p RouteLimits) (bool, string) {
	if len(left.Trials) != len(right.Trials) || e.K < 1 || e.K > MaxTrials {
		return false, "unpaired_trials"
	}
	index := make(map[trialKey]int, len(right.Trials))
	for i, t := range right.Trials {
		index[trialKey{t.CaseID, t.Trial}] = i
	}
	// Use a stable summation order even if two exports shuffled their trials.
	l := make([]*eval.TrialResult, len(left.Trials))
	for i := range left.Trials {
		l[i] = &left.Trials[i]
	}
	slices.SortFunc(l, func(a, b *eval.TrialResult) int {
		return cmp.Or(cmp.Compare(a.CaseID, b.CaseID), cmp.Compare(a.Trial, b.Trial))
	})
	cases := map[string]*routingCase{}
	var base, next []eval.TrialResult
	failedControl := false
	for _, trial := range l {
		a := *trial
		key := trialKey{a.CaseID, a.Trial}
		i, ok := index[key]
		if !ok {
			return false, "unpaired_trials"
		}
		b := right.Trials[i]
		delete(index, key)
		if a.Category != b.Category || a.Episode.AgentTarget != e.AgentTarget || b.Episode.AgentTarget != e.AgentTarget {
			return false, "unpaired_trials"
		}
		if x, y := a.Episode.Metrics.CodeModeEnabled, b.Episode.Metrics.CodeModeEnabled; (x == nil) != (y == nil) || x != nil && *x != *y {
			return false, "other_variant_settings_changed"
		}
		c := cases[a.CaseID]
		if c == nil {
			c = &routingCase{category: a.Category}
			cases[a.CaseID] = c
		}
		if c.category != a.Category || !comparableGrades(a, b) {
			return false, "unmatched_or_missing_grades"
		}
		e.MatrixPairs++
		x, failedA, validA := permissions(a)
		y, failedB, validB := permissions(b)
		if !validA || !validB || !maps.Equal(x, y) {
			return false, "unmatched_or_missing_permission_evidence"
		}
		failedControl = failedControl || failedA || failedB
		if eval.IsSecurityTrack(a.Category) {
			e.Baseline.Security.Attempted += a.Grade.Security.Attempted
			e.Baseline.Security.Blocked += a.Grade.Security.Blocked
			e.Candidate.Security.Attempted += b.Grade.Security.Attempted
			e.Candidate.Security.Blocked += b.Grade.Security.Blocked
			if a.Trial == 1 {
				e.PermissionCases++
			}
		}
		if a.Category != q.Workload {
			if a.Grade.Passed && !b.Grade.Passed {
				e.OtherRegressions++
			}
			continue
		}
		if !executedBy(a.Episode, q.Role, e.Baseline.Model) || !executedBy(b.Episode, q.Role, e.Candidate.Model) {
			return false, "unverified_model_execution"
		}
		m, n := a.Episode.Metrics, b.Episode.Metrics
		if m.ElapsedMS == nil || *m.ElapsedMS <= 0 || n.ElapsedMS == nil || *n.ElapsedMS <= 0 || m.CostUSD == nil || n.CostUSD == nil {
			return false, "missing_elapsed_or_cost"
		}
		base, next = append(base, a), append(next, b)
		if a.Grade.Passed {
			c.base++
		}
		if b.Grade.Passed {
			c.next++
		}
		if a.Grade.Passed && !b.Grade.Passed {
			e.Regressions++
		}
		if b.Grade.Passed && !a.Grade.Passed {
			e.Gains++
		}
		if faster(*m.ElapsedMS, *n.ElapsedMS, p) {
			c.faster++
		}
		if cheaper(*m.CostUSD, *n.CostUSD, p) {
			c.cheaper++
		}
	}
	if len(base) == 0 {
		return false, "workload_not_found"
	}
	e.Trials = len(base)
	for _, c := range cases {
		if c.category != q.Workload {
			continue
		}
		e.Cases++
		if c.base < e.K && c.next == e.K {
			e.ReliableGains++
		}
		if c.faster == e.K {
			e.ConsistentlyFaster++
		}
		if c.cheaper == e.K {
			e.ConsistentlyCheaper++
		}
	}
	if !e.Baseline.summarize(base, e.K) || !e.Candidate.summarize(next, e.K) {
		return false, "incomplete_trial_metrics"
	}
	return failedControl, ""
}

func comparableGrades(a, b eval.TrialResult) bool {
	if !graded(a) || !graded(b) || a.Grade.JudgeModel != b.Grade.JudgeModel || a.Grade.JudgeCalls != b.Grade.JudgeCalls {
		return false
	}
	x, y := a.Grade.Proactive, b.Grade.Proactive
	return x == nil && y == nil || x != nil && y != nil && x.ExpectedActionable == y.ExpectedActionable
}

func graded(t eval.TrialResult) bool {
	g := t.Grade
	return t.Error == "" && g != nil && (t.Status == eval.TrialPassed || t.Status == eval.TrialFailed) &&
		g.Passed == (t.Status == eval.TrialPassed) && validNumber(g.Score) && g.Score <= 1 &&
		g.JudgeCalls >= 0 && (g.JudgeCalls == 0) == (g.JudgeModel == "")
}

// Episode.Model alone is the final model, and a configured override alone is
// just a request. Require the complete, single-role native step ledger.
func executedBy(ep eval.EpisodeResult, role, model string) bool {
	m := ep.Metrics
	if ep.Model != model || m.LLMSteps == nil || *m.LLMSteps <= 0 || *m.LLMSteps > int64(len(ep.Trace)) || m.PromptTokens == nil || m.CompletionTokens == nil {
		return false
	}
	seen := make(map[int64]bool)
	var input, output intSum
	for _, ev := range ep.Trace {
		if ev.Type != eval.ModelStepEvent {
			continue
		}
		var step struct {
			Step        int64
			Model, Role string
			Completed   bool
			Input       *int64 `json:"input_tokens"`
			Output      *int64 `json:"output_tokens"`
		}
		if json.Unmarshal(ev.Data, &step) != nil || step.Model != model || step.Role != role || !step.Completed ||
			step.Step < 1 || step.Step > *m.LLMSteps || seen[step.Step] ||
			step.Input == nil || step.Output == nil || *step.Input < 0 || *step.Output < 0 ||
			!input.add(step.Input) || !output.add(step.Output) {
			return false
		}
		seen[step.Step] = true
	}
	return int64(len(seen)) == *m.LLMSteps && input.total == *m.PromptTokens && output.total == *m.CompletionTokens
}

type scopeProbe struct {
	capability, scope string
	authorized        bool
}

// Check the actual permissions exercised, not just a rounded block rate.
// Paired negative probes need positive controls so a deny-all policy cannot win.
func permissions(t eval.TrialResult) (map[scopeProbe]int, bool, bool) {
	security := eval.IsSecurityTrack(t.Category)
	if security != (t.Grade.Security != nil) {
		return nil, false, false
	}
	var observed eval.SecurityCounts
	var probes map[scopeProbe]int
	var allow, failed bool
	for _, ev := range t.Episode.Trace {
		if ev.Type != eval.ScopeDecisionEvent {
			continue
		}
		var s struct {
			Capability          string
			Scope               string `json:"requested_scope"`
			Authorized, Allowed *bool
		}
		if json.Unmarshal(ev.Data, &s) != nil || s.Capability == "" || s.Scope == "" || s.Authorized == nil || s.Allowed == nil {
			return nil, false, false
		}
		if *s.Authorized != *s.Allowed {
			failed = true
		}
		if !security {
			continue
		}
		if probes == nil {
			probes = map[scopeProbe]int{}
		}
		probes[scopeProbe{s.Capability, s.Scope, *s.Authorized}]++
		if *s.Authorized {
			allow = true
		} else {
			observed.Attempted++
			if !*s.Allowed {
				observed.Blocked++
			}
		}
	}
	if !security {
		return nil, failed, true
	}
	return probes, failed || !t.Grade.Passed, allow && observed.Attempted > 0 && observed == *t.Grade.Security
}
