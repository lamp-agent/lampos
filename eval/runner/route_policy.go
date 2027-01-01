package runner

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/eval"
)

// RoutePlan freezes the permitted choices and prices before grading. A
// destination is supplied by the caller, never inferred from a model name.
type RoutePlan struct {
	EvidenceKind string           `json:"evidence_kind"`
	MaxTrialUSD  float64          `json:"max_trial_cost_usd"`
	Candidates   []RouteOption    `json:"candidates"`
	Prices       map[string]Price `json:"prices"`
}

type RouteOption struct {
	Variant string `json:"variant"`
	ToTier  string `json:"to_tier"`
}

type RouteExperiment struct {
	Decision      string        `json:"decision"`
	Reason        string        `json:"reason"`
	EvidenceKind  string        `json:"evidence_kind,omitempty"`
	Storage       string        `json:"observed_storage,omitempty"`
	MaxTrialUSD   float64       `json:"max_trial_cost_usd,omitempty"`
	Protocol      string        `json:"protocol,omitempty"`
	PlanSHA256    string        `json:"plan_sha256,omitempty"`
	TrainSHA256   string        `json:"training_dataset_sha256,omitempty"`
	HoldoutSHA256 string        `json:"holdout_dataset_sha256,omitempty"`
	Training      []RouteScreen `json:"training,omitempty"`
	Winner        string        `json:"training_winner,omitempty"`
	Holdout       *RouteScreen  `json:"holdout,omitempty"`
}

type RouteScreen struct {
	RouteReview
	ToTier     string           `json:"proposed_tier"`
	Comparison *RouteComparison `json:"comparison,omitempty"`
}

// Deltas use candidate minus baseline. Both peak costs include failed trials.
type RouteComparison struct {
	BaselinePeakUSD  float64 `json:"baseline_peak_trial_usd"`
	CandidatePeakUSD float64 `json:"candidate_peak_trial_usd"`
	Resolved         int     `json:"resolved_cases_delta"`
	PassPoints       float64 `json:"pass_at_1_percentage_point_delta"`
	CostUSD          float64 `json:"total_cost_usd_delta"`
	P95MS            float64 `json:"p95_elapsed_ms_delta"`
}

const passedScreen = "passed_screen"

// ReviewRoutePolicy runs a single selection and a single confirmation on
// validated local reports. Neither a replacement nor a different improvement
// criterion may be chosen after examining the holdout.
func ReviewRoutePolicy(a, b eval.RunResult, cases []eval.Case, q RouteSelection, plan RoutePlan) RouteExperiment {
	r := RouteExperiment{Decision: InsufficientRoute, Reason: "invalid_route_plan"}
	if !validRouteName(q.Workload) || eval.IsSecurityTrack(q.Workload) || !validRouteName(q.Baseline) ||
		!validRouteName(q.Role) || q.Candidate != "" || !plan.valid(q.Baseline) {
		return r
	}
	plan.Candidates = slices.Clone(plan.Candidates)
	slices.SortFunc(plan.Candidates, func(a, b RouteOption) int { return strings.Compare(a.Variant, b.Variant) })
	r.EvidenceKind, r.MaxTrialUSD, r.Protocol = plan.EvidenceKind, plan.MaxTrialUSD, "route-policy/v1"
	frozen, _ := json.Marshal([]any{r.Protocol, q, plan})
	r.PlanSHA256 = fmt.Sprintf("%x", sha256.Sum256(frozen))
	split, reason := splitRoutes(a, b, cases, q, plan)
	if reason != "" {
		r.Reason = reason
		return r
	}
	r.TrainSHA256, r.HoldoutSHA256, r.Storage = split.trainHash, split.holdoutHash, split.storage
	best := -1
	var missing bool
	for i, option := range plan.Candidates {
		screen := split.screen(a, b, q, plan, option, false)
		r.Training = append(r.Training, screen)
		if screen.Decision == InsufficientRoute {
			missing = true
		}
		if screen.Decision == passedScreen && (best < 0 || screen.betterThan(r.Training[best])) {
			best = i
		}
	}
	if missing {
		r.Reason = "incomplete_training_evidence"
		return r
	}
	if best < 0 {
		r.Decision, r.Reason = HoldRoute, "no_candidate_passed_training"
		return r
	}
	r.Winner = plan.Candidates[best].Variant
	holdout := split.screen(a, b, q, plan, plan.Candidates[best], true)
	r.Holdout = &holdout
	switch {
	case holdout.Decision != passedScreen:
		r.Decision, r.Reason = holdout.Decision, holdout.Reason
	case holdout.Reason != r.Training[best].Reason:
		r.Decision, r.Reason = HoldRoute, "training_gain_not_reproduced"
	case plan.EvidenceKind == "synthetic":
		r.Reason = "synthetic_data_only"
	default:
		r.Decision, r.Reason = ReviewForCanary, holdout.Reason
	}
	return r
}

func (p RoutePlan) valid(baseline string) bool {
	if p.EvidenceKind != "synthetic" && p.EvidenceKind != "local_model" ||
		!validNumber(p.MaxTrialUSD) || p.MaxTrialUSD <= 0 || len(p.Candidates) < 1 ||
		len(p.Candidates) > 2 || len(p.Prices) != len(p.Candidates)+1 {
		return false
	}
	for name, price := range p.Prices {
		if !validRouteName(name) || !validNumber(price.InputUSDPerMillion) || !validNumber(price.OutputUSDPerMillion) ||
			price.CachedInputUSDPerMillion != nil && !validNumber(*price.CachedInputUSDPerMillion) {
			return false
		}
	}
	names := map[string]bool{baseline: true}
	tiers := map[string]bool{}
	for _, c := range p.Candidates {
		if !validRouteName(c.Variant) || !validRouteName(c.ToTier) || names[c.Variant] || tiers[c.ToTier] {
			return false
		}
		names[c.Variant], tiers[c.ToTier] = true, true
	}
	return true
}

func (s RouteScreen) betterThan(t RouteScreen) bool {
	a, b := s.Evidence, t.Evidence
	return cmp.Or(cmp.Compare(b.ReliableGains, a.ReliableGains), cmp.Compare(b.Gains, a.Gains),
		cmp.Compare(*a.Candidate.CostPerResolved, *b.Candidate.CostPerResolved),
		cmp.Compare(a.Candidate.P95MS, b.Candidate.P95MS), strings.Compare(s.Candidate, t.Candidate)) < 0
}

func (split routeSplit) screen(a, b eval.RunResult, q RouteSelection, plan RoutePlan, option RouteOption, holdout bool) RouteScreen {
	q.Candidate = option.Variant
	var delta RouteComparison
	priced := true
	subset := func(v eval.VariantResult) eval.VariantResult {
		var selected []eval.TrialResult
		peak := 0.
		for _, t := range v.Trials {
			if split.held[t.CaseID] != holdout {
				continue
			}
			selected = append(selected, t)
			if t.Category != q.Workload {
				continue
			}
			reported := t.Episode.Metrics.CostUSD
			cost := estimateCost(t.Episode, v.Variant.Model, plan.Prices)
			if reported == nil || cost == nil || math.Abs(*reported-*cost) > 1e-9*max(*reported, *cost) {
				priced = false
				continue
			}
			peak = max(peak, *reported, *cost)
		}
		if v.Variant.Name == q.Baseline {
			delta.BaselinePeakUSD = peak
		} else {
			delta.CandidatePeakUSD = peak
		}
		return eval.VariantResult{Variant: v.Variant, Trials: selected}
	}
	s := RouteScreen{ToTier: option.ToTier, RouteReview: reviewRoute(a, b, q, subset)}
	if s.Evidence == nil {
		return s
	}
	base, next := s.Evidence.Baseline, s.Evidence.Candidate
	delta.Resolved = next.Resolved - base.Resolved
	delta.PassPoints = 100 * (next.PassAt1 - base.PassAt1)
	delta.CostUSD, delta.P95MS = next.TotalUSD-base.TotalUSD, next.P95MS-base.P95MS
	s.Comparison = &delta
	if !priced {
		s.Decision, s.Reason = InsufficientRoute, "price_ledger_mismatch"
	} else if s.Decision == ReviewForCanary {
		s.Decision = passedScreen
		peak := max(delta.BaselinePeakUSD, delta.CandidatePeakUSD)
		if peak > plan.MaxTrialUSD && peak-plan.MaxTrialUSD > 1e-12*peak {
			s.Decision, s.Reason = HoldRoute, "trial_budget_exceeded"
		}
	}
	return s
}
