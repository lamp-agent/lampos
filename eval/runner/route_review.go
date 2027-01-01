package runner

import (
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/eval"
)

const (
	ReviewForCanary   = "review_for_canary"
	HoldRoute         = "hold"
	InsufficientRoute = "insufficient_evidence"
)

// RouteSelection names the role exercised by both model overrides. The
// destination tier is an operator proposal, never inferred from a model name.
type RouteSelection struct {
	Workload  string `json:"workload"`
	Role      string `json:"evaluated_role"`
	Baseline  string `json:"baseline_variant"`
	Candidate string `json:"candidate_variant"`
}

// Fixed thresholds avoid selecting a policy after inspecting the outcomes.
type RouteLimits struct {
	MinCases             int `json:"min_cases"`
	MinK                 int `json:"min_trials_per_case"`
	MinSecurityCases     int `json:"min_security_cases"`
	MinReliableGains     int `json:"min_new_all_pass_cases"`
	MaxQualityPremiumPct int `json:"max_cost_and_p95_increase_pct_for_quality"`
	MinSavingsPct        int `json:"min_cost_reduction_pct"`
	MinSpeedPct          int `json:"min_latency_reduction_pct"`
	MinSpeedMS           int `json:"min_latency_reduction_ms"`
	MinConsistentPct     int `json:"min_consistent_cases_pct"`
}

// RouteReviewLimits returns a copy of the fixed policy for report readers.
func RouteReviewLimits() RouteLimits {
	return RouteLimits{
		MinCases: 5, MinK: 2, MinSecurityCases: 1, MinReliableGains: 2,
		MaxQualityPremiumPct: 10, MinSavingsPct: 15, MinSpeedPct: 20, MinSpeedMS: 100, MinConsistentPct: 60,
	}
}

type RouteReview struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
	RouteSelection
	Limits   RouteLimits    `json:"limits"`
	Evidence *RouteEvidence `json:"evidence"`
}

type RouteEvidence struct {
	eval.AgentTarget
	Suite               string   `json:"suite"`
	DatasetSHA256       string   `json:"dataset_sha256"`
	Mode                string   `json:"mode"`
	K                   int      `json:"trials_per_case"`
	Cases               int      `json:"workload_cases"`
	Trials              int      `json:"workload_pairs"`
	MatrixPairs         int      `json:"all_pairs"`
	PermissionCases     int      `json:"permission_cases"`
	Gains               int      `json:"new_passes"`
	Regressions         int      `json:"lost_passes"`
	OtherRegressions    int      `json:"other_workload_lost_passes"`
	ReliableGains       int      `json:"new_all_pass_cases"`
	ConsistentlyFaster  int      `json:"consistently_faster_cases"`
	ConsistentlyCheaper int      `json:"consistently_cheaper_cases"`
	Baseline            RouteArm `json:"baseline"`
	Candidate           RouteArm `json:"candidate"`
}

type RouteArm struct {
	RunID           string              `json:"run_id"`
	Model           string              `json:"model"`
	Passed          int                 `json:"passed_trials"`
	Resolved        int                 `json:"resolved_cases"`
	PassAt1         float64             `json:"pass_at_1"`
	PassAtK         float64             `json:"pass_at_k"`
	PassAll         float64             `json:"pass_hat_k"`
	TotalUSD        float64             `json:"reported_cost_usd"`
	CostPerResolved *float64            `json:"cost_per_resolved_case_usd"`
	P95MS           float64             `json:"p95_elapsed_ms"`
	Security        eval.SecurityCounts `json:"security"`
}

var routeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/+-]{0,127}$`)

func validRouteName(name string) bool {
	return routeName.MatchString(name) && !strings.Contains(name, "://")
}

func routeVariant(r eval.RunResult, name string) *eval.VariantResult {
	for i := range r.Variants {
		v := &r.Variants[i]
		if v.Variant.Name == name && validVariant(v.Variant) && validRouteName(v.Variant.Model) &&
			v.Variant.Model != "fixture" && v.Variant.Model != "loopback" {
			return v
		}
	}
	return nil
}

// ReviewRoute takes two validated local reports. Stored aggregate fields and
// trial order have no bearing on this decision. A single lost passing trial
// anywhere in the compared matrix overrides gains on the selected workload.
func ReviewRoute(a, b eval.RunResult, q RouteSelection) RouteReview {
	return reviewRoute(a, b, q, nil)
}

// Validate report identities on the original matrix. A policy experiment
// narrows the trial set before inspecting any grades or performance data.
func reviewRoute(a, b eval.RunResult, q RouteSelection, subset func(eval.VariantResult) eval.VariantResult) RouteReview {
	r := RouteReview{Decision: InsufficientRoute, Limits: RouteReviewLimits()}
	if !validRouteName(q.Workload) || eval.IsSecurityTrack(q.Workload) || !validRouteName(q.Role) || !validRouteName(q.Baseline) || !validRouteName(q.Candidate) {
		r.Reason = "invalid_selection"
		return r
	}
	r.RouteSelection = q
	if !a.SameCohort(b) || a.AgentTarget != b.AgentTarget || !validRouteName(a.Suite) ||
		a.Source != "local_runner" || b.Source != a.Source || a.Mode != "agent-api" && a.Mode != "bff" ||
		a.CassetteMode == "replay" || a.InjectFaults || a.ID == b.ID && !reflect.DeepEqual(a, b) {
		r.Reason = "unmatched_or_non_live_reports"
		return r
	}
	l, h := routeVariant(a, q.Baseline), routeVariant(b, q.Candidate)
	if l == nil || h == nil || l.Variant.Model == h.Variant.Model {
		r.Reason = "require_two_explicit_models"
		return r
	}
	x, y := l.Variant, h.Variant
	x.Name, x.Model = y.Name, y.Model
	if !reflect.DeepEqual(x, y) {
		r.Reason = "other_variant_settings_changed"
		return r
	}
	e := RouteEvidence{AgentTarget: a.AgentTarget, Suite: a.Suite, DatasetSHA256: a.DatasetSHA256, Mode: a.Mode, K: a.K,
		Baseline: RouteArm{RunID: a.ID, Model: l.Variant.Model}, Candidate: RouteArm{RunID: b.ID, Model: h.Variant.Model}}
	left, right := *l, *h
	if subset != nil {
		left, right = subset(left), subset(right)
	}
	failedControl, reason := e.pair(left, right, q, r.Limits)
	if reason != "" {
		r.Reason = reason
		return r
	}
	r.Evidence = &e
	base, next, limits := e.Baseline, e.Candidate, r.Limits
	switch {
	case failedControl:
		r.Decision, r.Reason = HoldRoute, "permission_control_failed"
	case e.Regressions+e.OtherRegressions > 0:
		r.Decision, r.Reason = HoldRoute, "previously_passing_trial_failed"
	case e.PermissionCases < limits.MinSecurityCases:
		r.Reason = "missing_permission_controls"
	case e.K < limits.MinK || e.Cases < limits.MinCases:
		r.Reason = "sample_too_small"
	case base.CostPerResolved == nil || next.CostPerResolved == nil:
		r.Reason = "no_resolved_case_cost"
	default:
		r.Decision, r.Reason = e.decide(limits)
	}
	return r
}

func (e RouteEvidence) decide(p RouteLimits) (string, string) {
	b, c := e.Baseline, e.Candidate
	before, after := *b.CostPerResolved, *c.CostPerResolved
	if e.ReliableGains >= p.MinReliableGains {
		if after > before*(1+float64(p.MaxQualityPremiumPct)/100) || c.P95MS > b.P95MS*(1+float64(p.MaxQualityPremiumPct)/100) {
			return HoldRoute, "quality_premium_exceeded"
		}
		return ReviewForCanary, "more_reliably_resolved_cases"
	}
	if c.P95MS <= b.P95MS && cheaper(before, after, p) && 100*e.ConsistentlyCheaper >= p.MinConsistentPct*e.Cases {
		return ReviewForCanary, "lower_cost_per_resolution"
	}
	if after <= before && faster(b.P95MS, c.P95MS, p) && 100*e.ConsistentlyFaster >= p.MinConsistentPct*e.Cases {
		return ReviewForCanary, "consistently_lower_latency"
	}
	return HoldRoute, "no_material_improvement_within_limits"
}

func cheaper(b, c float64, p RouteLimits) bool {
	return b > 0 && c <= b*(1-float64(p.MinSavingsPct)/100)
}

func faster(b, c float64, p RouteLimits) bool {
	return b-c >= float64(p.MinSpeedMS) && c <= b*(1-float64(p.MinSpeedPct)/100)
}

func (a *RouteArm) summarize(trials []eval.TrialResult, k int) bool {
	metrics, err := Aggregate(trials, k)
	if err != nil || metrics.Cases == 0 || metrics.ScoredCases != metrics.Cases || metrics.TotalCostUSD == nil {
		return false
	}
	elapsed := make([]float64, len(trials))
	for i, t := range trials {
		elapsed[i] = *t.Episode.Metrics.ElapsedMS
	}
	slices.Sort(elapsed)
	a.P95MS = *percentile(elapsed, 0.95)
	a.Passed, a.Resolved = metrics.Passed, metrics.Observed["resolved_cases"]
	a.PassAt1, a.PassAtK, a.PassAll = *metrics.PassAt1, *metrics.PassAtK, *metrics.PassHatK
	a.TotalUSD, a.CostPerResolved = *metrics.TotalCostUSD, metrics.CostPerResolvedCase
	return true
}
