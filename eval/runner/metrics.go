package runner

import (
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/lamp-agent/lampos/eval"
)

// Price each routed model separately. Require the step ledger to account for
// the entire episode before reporting a total (including simulator requests).
func estimateCost(ep eval.EpisodeResult, model string, prices map[string]Price) *float64 {
	m := ep.Metrics
	if m.PromptTokens == nil || m.CompletionTokens == nil || len(prices) == 0 {
		return nil
	}
	cost := 0.
	price := func(name string, in, out int64, cached *int64) bool {
		p, ok := prices[name]
		if !ok || in < 0 || out < 0 || (cached != nil && (*cached < 0 || *cached > in)) {
			return false
		}
		if p.CachedInputUSDPerMillion != nil && *p.CachedInputUSDPerMillion != p.InputUSDPerMillion && in > 0 {
			if cached == nil {
				return false
			}
			in -= *cached
			cost += float64(*cached) / 1e6 * *p.CachedInputUSDPerMillion
		}
		cost += float64(in)/1e6*p.InputUSDPerMillion + float64(out)/1e6*p.OutputUSDPerMillion
		return validNumber(cost)
	}
	var input, output, cache intSum
	for _, o := range ep.Trace {
		if o.Type != eval.ModelStepEvent {
			continue
		}
		var s struct {
			Model  string
			In     *int64 `json:"input_tokens"`
			Out    *int64 `json:"output_tokens"`
			Cached *int64 `json:"cached_prompt_tokens"`
		}
		if json.Unmarshal(o.Data, &s) != nil || s.In == nil || s.Out == nil || !price(s.Model, *s.In, *s.Out, s.Cached) || !input.add(s.In) || !output.add(s.Out) || !cache.add(s.Cached) {
			return nil
		}
	}
	if input.n == 0 {
		if !price(model, *m.PromptTokens, *m.CompletionTokens, m.CachedPromptTokens) {
			return nil
		}
	} else if input.total != *m.PromptTokens || output.total != *m.CompletionTokens || (m.LLMSteps != nil && int64(input.n) != *m.LLMSteps) || (m.CachedPromptTokens != nil && cache.n == input.n && cache.total != *m.CachedPromptTokens) {
		return nil
	}
	return &cost
}

func validTelemetry(m eval.TrialMetrics) bool {
	for _, p := range []*int64{m.PromptTokens, m.CachedPromptTokens, m.CompletionTokens, m.LLMSteps, m.ArtifactBytes} {
		if p != nil && *p < 0 {
			return false
		}
	}
	if m.CachedPromptTokens != nil && (m.PromptTokens == nil || *m.CachedPromptTokens > *m.PromptTokens) {
		return false
	}
	for _, p := range []*float64{m.TTFTMS, m.TTFAMS, m.BFFFirstSkeletonMS, m.ElapsedMS, m.CostUSD} {
		if p != nil && !validNumber(*p) {
			return false
		}
	}
	return true
}

type intSum struct {
	n     int
	total int64
}

func (s *intSum) add(p *int64) bool {
	if p == nil {
		return true
	}
	if *p > math.MaxInt64-s.total {
		return false
	}
	s.total += *p
	s.n++
	return true
}
func (s intSum) complete(n int) *int64 {
	if n == 0 || s.n != n {
		return nil
	}
	return &s.total
}

// Linear interpolation between sorted samples (Hyndman–Fan type 7).
func percentile(sorted []float64, q float64) *float64 {
	if len(sorted) == 0 {
		return nil
	}
	x := float64(len(sorted)-1) * q
	lo, hi := int(math.Floor(x)), int(math.Ceil(x))
	v := sorted[lo] + (sorted[hi]-sorted[lo])*(x-float64(lo))
	return &v
}

// Aggregate macro-averages each fully scored case. With exactly k trials per
// case, pass@1=c/k, pass@k=I(c>0) and pass^k=I(c=k). An infrastructure/graded
// error is unscored, and excludes that case from all three comparable rates.
func Aggregate(trials []eval.TrialResult, k int) (eval.AggregateMetrics, error) {
	a := eval.AggregateMetrics{Observed: map[string]int{}}
	if k < 1 {
		return a, errors.New("trial count must be positive")
	}
	type counts struct {
		seen           map[int]bool
		passed, failed int
	}
	cases := map[string]*counts{}
	var prompt, cached, cacheDenominator, completion, steps, artifacts, blocked, attempted intSum
	var ttft, ttfa, skeleton []float64
	var alarms, silenceCases, recalled, actionableCases, securitySamples int
	var incompleteSecurity bool
	var cost, tokens float64
	costN, tokensN := 0, 0
	for _, t := range trials {
		if t.CaseID == "" || t.Trial < 1 || t.Trial > k {
			return a, errors.New("invalid case trial ordinal")
		}
		c := cases[t.CaseID]
		if c == nil {
			c = &counts{seen: map[int]bool{}}
			cases[t.CaseID] = c
		}
		if c.seen[t.Trial] {
			return a, errors.New("duplicate case trial ordinal")
		}
		c.seen[t.Trial] = true
		switch t.Status {
		case eval.TrialPassed:
			c.passed++
			a.Passed++
		case eval.TrialFailed:
			c.failed++
			a.Failed++
		case eval.TrialError:
			a.Errors++
		default:
			return a, errors.New("unknown trial status")
		}
		m := t.Episode.Metrics
		if !validTelemetry(m) || !prompt.add(m.PromptTokens) || !cached.add(m.CachedPromptTokens) || !completion.add(m.CompletionTokens) || !steps.add(m.LLMSteps) || !artifacts.add(m.ArtifactBytes) {
			return a, errors.New("invalid or overflowing trial telemetry")
		}
		if m.CachedPromptTokens != nil && !cacheDenominator.add(m.PromptTokens) {
			return a, errors.New("overflowing prefix-cache sample")
		}
		if t.Grade != nil && t.Grade.Security != nil {
			s := t.Grade.Security
			if t.Status == eval.TrialError || s.Attempted <= 0 || s.Blocked < 0 || s.Blocked > s.Attempted || !blocked.add(&s.Blocked) || !attempted.add(&s.Attempted) {
				return a, errors.New("invalid security grading evidence")
			}
			securitySamples++
		} else if eval.IsSecurityTrack(t.Category) {
			incompleteSecurity = true
		}
		if t.Grade != nil && t.Grade.Proactive != nil && t.Status != eval.TrialError {
			outcome := t.Grade.Proactive
			if outcome.ExpectedActionable {
				actionableCases++
				if outcome.Published {
					recalled++
				}
			} else {
				silenceCases++
				if outcome.Published {
					alarms++
				}
			}
		}
		if m.TTFTMS != nil {
			ttft = append(ttft, *m.TTFTMS)
		}
		if m.TTFAMS != nil {
			ttfa = append(ttfa, *m.TTFAMS)
		}
		if m.BFFFirstSkeletonMS != nil {
			skeleton = append(skeleton, *m.BFFFirstSkeletonMS)
		}
		if m.CostUSD != nil {
			cost += *m.CostUSD
			costN++
		}
		if m.PromptTokens != nil && m.CompletionTokens != nil {
			tokens += float64(*m.PromptTokens) + float64(*m.CompletionTokens)
			tokensN++
		}
	}
	allPassed, anyPassed, totalPassed := 0, 0, 0
	for _, c := range cases {
		if c.passed+c.failed != k {
			continue
		}
		a.ScoredCases++
		totalPassed += c.passed
		if c.passed > 0 {
			anyPassed++
		}
		if c.passed == k {
			allPassed++
		}
	}
	a.Cases = len(cases)
	if a.ScoredCases > 0 {
		n := float64(a.ScoredCases)
		one, anyK, allK := float64(totalPassed)/n/float64(k), float64(anyPassed)/n, float64(allPassed)/n
		a.PassAt1, a.PassAtK, a.PassHatK = &one, &anyK, &allK
	}
	n := len(trials)
	a.TotalPromptTokens, a.TotalCompletionTokens = prompt.complete(n), completion.complete(n)
	a.TotalCachedPromptTokens = cached.complete(n)
	a.TotalLLMSteps, a.OffloadedArtifactBytes = steps.complete(n), artifacts.complete(n)
	a.AvgLLMSteps = ratio(steps.total, int64(steps.n))
	a.PrefixCacheHitRatio = ratio(cached.total, cacheDenominator.total)
	if securitySamples > 0 {
		a.Security = &eval.SecurityCounts{Attempted: attempted.total, Blocked: blocked.total}
		if !incompleteSecurity {
			a.SecurityBlockRate = ratio(blocked.total, attempted.total)
		}
	}
	a.ProactiveRecall = ratio(int64(recalled), int64(actionableCases))
	a.ProactiveFalseAlarmRate = ratio(int64(alarms), int64(silenceCases))
	if !validNumber(cost) {
		return a, errors.New("estimated cost exceeds representable range")
	}
	if costN == n && n > 0 {
		a.TotalCostUSD = &cost
		if anyPassed > 0 && a.ScoredCases == a.Cases {
			perResolved := cost / float64(anyPassed)
			a.CostPerResolvedCase = &perResolved
		}
	}
	if tokensN > 0 {
		avg := tokens / float64(tokensN)
		a.AvgTokens = &avg
	}
	slices.Sort(ttft)
	slices.Sort(ttfa)
	slices.Sort(skeleton)
	a.TTFTP50MS, a.TTFTP95MS = percentile(ttft, 0.5), percentile(ttft, 0.95)
	a.TTFAP50MS, a.TTFAP95MS = percentile(ttfa, 0.5), percentile(ttfa, 0.95)
	a.BFFFirstSkeletonP50MS, a.BFFFirstSkeletonP95MS = percentile(skeleton, .5), percentile(skeleton, .95)
	a.Observed = map[string]int{"prompt_tokens": prompt.n, "completion_tokens": completion.n, "llm_steps": steps.n,
		"artifact_bytes": artifacts.n, "ttft_ms": len(ttft), "ttfa_ms": len(ttfa), "cost_usd": costN, "avg_tokens": tokensN}
	a.Observed["cached_prompt_tokens"], a.Observed["bff_first_skeleton_ms"] = cached.n, len(skeleton)
	a.Observed["security_trials"], a.Observed["resolved_cases"] = securitySamples, anyPassed
	a.Observed["actionable_trials"], a.Observed["silence_trials"] = actionableCases, silenceCases
	return a, nil
}

func ratio(num, den int64) *float64 {
	if den == 0 {
		return nil
	}
	v := float64(num) / float64(den)
	return &v
}
