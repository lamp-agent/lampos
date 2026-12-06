package runner

import (
	"encoding/json"
	"fmt"
	"html"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

// NamedVariant exposes the common one-factor CLI ablations. Explicit
// Variant values can combine overrides or choose a deployment's model.
func NamedVariant(name string) (eval.Variant, error) {
	v := eval.Variant{Name: name}
	off, one := false, 1
	switch name {
	case "default":
	case "codemode-off":
		v.CodeModeEnabled = &off
	case "short-context":
		v.MaxRecentTurns = &one
	case "short-tool-history":
		v.KeepFullToolTurns = &one
	case "call-sync-off":
		v.SyncCallContext = &off
	default:
		id, ok := strings.CutPrefix(name, "disable:")
		if !ok {
			return eval.Variant{}, fmt.Errorf("unknown predefined variant %q", name)
		}
		v.DisabledMiddleware = []string{id}
		if err := api.ValidateDisabledMiddleware(v.DisabledMiddleware); err != nil {
			return eval.Variant{}, err
		}
	}
	return v, nil
}

func writeJSON(w io.Writer, value any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(value)
}
func JSON(w io.Writer, run eval.RunResult) error { return writeJSON(w, run) }

func cell(s string) string {
	return strings.NewReplacer("\\", "\\\\", "|", "\\|", "[", "\\[", "]", "\\]", "*", "\\*", "_", "\\_", "\n", " ", "\r", " ").Replace(html.EscapeString(s))
}
func dollars(v *float64) string {
	if v == nil {
		return "—"
	}
	return strconv.FormatFloat(*v, 'g', 6, 64)
}
func count(v *int64) string {
	if v == nil {
		return "—"
	}
	return strconv.FormatInt(*v, 10)
}
func number(v *float64) string {
	if v == nil {
		return "—"
	}
	return strconv.FormatFloat(*v, 'f', 3, 64)
}
func Markdown(w io.Writer, r eval.RunResult) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\nRun %s · %d trials per case\n\n", cell(r.Suite), cell(r.ID), r.K)
	if r.AgentID != "" {
		fmt.Fprintf(&b, "Agent %s · version %d\n\n", cell(r.AgentID), r.AgentVersion)
	}
	if r.Mode != "" || r.CassetteMode != "" {
		fmt.Fprintf(&b, "Mode %s · cassette %s · injected faults %t\n\n", cell(r.Mode), cell(r.CassetteMode), r.InjectFaults)
	}
	if r.IncompleteReason != "" {
		fmt.Fprintf(&b, "Incomplete run (%s).\n\n", cell(r.IncompleteReason))
	}
	b.WriteString("| Variant | Scored cases | Passed / failed / errors | pass@1 | pass@k | pass^k | Avg tokens | TTFT p50 / p95 (ms) | TTFA p50 / p95 (ms) | Episode cost (USD) |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, v := range r.Variants {
		m := v.Metrics
		fmt.Fprintf(&b, "| %s | %d/%d | %d / %d / %d | %s | %s | %s | %s | %s / %s | %s / %s | %s |\n",
			cell(v.Variant.Name), m.ScoredCases, m.Cases, m.Passed, m.Failed, m.Errors,
			number(m.PassAt1), number(m.PassAtK), number(m.PassHatK), number(m.AvgTokens),
			number(m.TTFTP50MS), number(m.TTFTP95MS), number(m.TTFAP50MS), number(m.TTFAP95MS), dollars(m.TotalCostUSD))
	}
	b.WriteString("\nPass rates average cases with all trials scored. A dash marks unavailable telemetry. Episode costs cover the candidate and supporting model calls. Each trial records judge usage separately in its grade.\n")
	b.WriteString("\n| Variant | Total prompt tokens | Total completion tokens | LLM steps | Offloaded artifact bytes | Token samples | TTFT samples | TTFA samples |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, v := range r.Variants {
		m := v.Metrics
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %d | %d | %d |\n", cell(v.Variant.Name), count(m.TotalPromptTokens), count(m.TotalCompletionTokens), count(m.TotalLLMSteps), count(m.OffloadedArtifactBytes), m.Observed["avg_tokens"], m.Observed["ttft_ms"], m.Observed["ttfa_ms"])
	}
	b.WriteString("\n| Variant | Track | pass@1 | pass^k | Security blocked / attempted | Block rate | Prefix cache hit ratio | Avg LLM steps | Code Mode reduction (%) | USD per resolved case | BFF first skeleton p50 / p95 (ms) | Proactive false-alarm rate / recall |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, v := range r.Variants {
		row := func(track string, m eval.AggregateMetrics) {
			checks := "—"
			if m.Security != nil {
				checks = fmt.Sprintf("%d / %d", m.Security.Blocked, m.Security.Attempted)
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s / %s | %s / %s |\n", cell(v.Variant.Name), cell(track), number(m.PassAt1), number(m.PassHatK), checks, number(m.SecurityBlockRate), number(m.PrefixCacheHitRatio), number(m.AvgLLMSteps), number(m.CodeModeTurnReductionPct), dollars(m.CostPerResolvedCase), number(m.BFFFirstSkeletonP50MS), number(m.BFFFirstSkeletonP95MS), number(m.ProactiveFalseAlarmRate), number(m.ProactiveRecall))
		}
		row("All tracks", v.Metrics)
		for _, track := range slices.Sorted(maps.Keys(v.Tracks)) {
			row(track, v.Tracks[track])
		}
	}
	b.WriteString("\nPrefix cache hit ratio weights trials by observed prompt tokens. Code Mode reduction compares successful matched trials with a measured disabled control. Cost per resolved case divides spend across all attempts by the number of fully scored cases with at least one pass.\n")
	_, err := io.WriteString(w, b.String())
	return err
}

type Delta struct {
	Baseline              string   `json:"baseline_variant"`
	Candidate             string   `json:"candidate_variant"`
	Comparable            bool     `json:"comparable"`
	PassAt1               *float64 `json:"pass_at_1"`
	PassAtK               *float64 `json:"pass_at_k"`
	PassHatK              *float64 `json:"pass_hat_k"`
	AvgTokens             *float64 `json:"avg_tokens"`
	TTFTP95MS             *float64 `json:"ttft_p95_ms"`
	TTFAP95MS             *float64 `json:"ttfa_p95_ms"`
	CostUSD               *float64 `json:"cost_usd"`
	SecurityBlockRate     *float64 `json:"security_block_rate"`
	PrefixCacheHitRatio   *float64 `json:"prefix_cache_hit_ratio"`
	AvgLLMSteps           *float64 `json:"avg_llm_steps"`
	BFFFirstSkeletonP95MS *float64 `json:"bff_first_skeleton_p95_ms"`
	CostPerResolvedCase   *float64 `json:"cost_per_resolved_case"`
}
type Comparison struct {
	BaselineID  string  `json:"baseline_id"`
	CandidateID string  `json:"candidate_id"`
	Deltas      []Delta `json:"deltas"`
}

func difference(a, b *float64) *float64 {
	if a == nil || b == nil {
		return nil
	}
	d := *b - *a
	return &d
}

// Matching case IDs and grading coverage prevent a dataset change or a missing
// case from appearing as a quality regression. Trial iteration order is immaterial.
func coverage(trials []eval.TrialResult, k int) []string {
	passedOrFailed := map[string]int{}
	for _, t := range trials {
		if _, seen := passedOrFailed[t.CaseID]; !seen {
			passedOrFailed[t.CaseID] = 0
		}
		if t.Status == eval.TrialPassed || t.Status == eval.TrialFailed {
			passedOrFailed[t.CaseID]++
		}
	}
	names := make([]string, 0, len(passedOrFailed))
	for id, n := range passedOrFailed {
		names = append(names, fmt.Sprintf("%t/%s", n == k, id))
	}
	slices.Sort(names)
	return names
}

// Partial latency and token averages must measure the same trials on both
// sides. Equal sample counts alone can conceal completely different cases.
func pairedMetric(a, b eval.VariantResult, has func(eval.TrialMetrics) bool) bool {
	type key struct {
		id    string
		trial int
	}
	observed := func(v eval.VariantResult) map[key]bool {
		s := make(map[key]bool)
		for _, t := range v.Trials {
			if has(t.Episode.Metrics) {
				s[key{t.CaseID, t.Trial}] = true
			}
		}
		return s
	}
	return maps.Equal(observed(a), observed(b))
}

func securityCoverage(v eval.VariantResult) map[trialKey]int64 {
	checks := make(map[trialKey]int64)
	for _, t := range v.Trials {
		if t.Grade != nil && t.Grade.Security != nil {
			checks[trialKey{t.CaseID, t.Trial}] = t.Grade.Security.Attempted
		}
	}
	return checks
}

// Compare joins variants by name. Single-variant runs compare directly so
// an independently recorded baseline can be compared with a named ablation.
func Compare(a, b eval.RunResult) Comparison {
	c := Comparison{BaselineID: a.ID, CandidateID: b.ID, Deltas: []Delta{}}
	appendPair := func(left, right *eval.VariantResult) {
		d := Delta{}
		if left != nil {
			d.Baseline = left.Variant.Name
		}
		if right != nil {
			d.Candidate = right.Variant.Name
		}
		if left != nil && right != nil && a.SameCohort(b) && slices.Equal(coverage(left.Trials, a.K), coverage(right.Trials, b.K)) {
			d.Comparable = true
			l, r := left.Metrics, right.Metrics
			d.PassAt1 = difference(l.PassAt1, r.PassAt1)
			d.PassAtK = difference(l.PassAtK, r.PassAtK)
			d.PassHatK = difference(l.PassHatK, r.PassHatK)
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.PromptTokens != nil && m.CompletionTokens != nil }) {
				d.AvgTokens = difference(l.AvgTokens, r.AvgTokens)
			}
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.TTFTMS != nil }) {
				d.TTFTP95MS = difference(l.TTFTP95MS, r.TTFTP95MS)
			}
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.TTFAMS != nil }) {
				d.TTFAP95MS = difference(l.TTFAP95MS, r.TTFAP95MS)
			}
			d.CostUSD = difference(l.TotalCostUSD, r.TotalCostUSD)
			d.CostPerResolvedCase = difference(l.CostPerResolvedCase, r.CostPerResolvedCase)
			if maps.Equal(securityCoverage(*left), securityCoverage(*right)) {
				d.SecurityBlockRate = difference(l.SecurityBlockRate, r.SecurityBlockRate)
			}
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.CachedPromptTokens != nil }) {
				d.PrefixCacheHitRatio = difference(l.PrefixCacheHitRatio, r.PrefixCacheHitRatio)
			}
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.LLMSteps != nil }) {
				d.AvgLLMSteps = difference(l.AvgLLMSteps, r.AvgLLMSteps)
			}
			if pairedMetric(*left, *right, func(m eval.TrialMetrics) bool { return m.BFFFirstSkeletonMS != nil }) {
				d.BFFFirstSkeletonP95MS = difference(l.BFFFirstSkeletonP95MS, r.BFFFirstSkeletonP95MS)
			}
		}
		c.Deltas = append(c.Deltas, d)
	}
	if len(a.Variants) == 1 && len(b.Variants) == 1 {
		appendPair(&a.Variants[0], &b.Variants[0])
		return c
	}
	byName := map[string]*eval.VariantResult{}
	for i := range b.Variants {
		v := &b.Variants[i]
		byName[v.Variant.Name] = v
	}
	for i := range a.Variants {
		v := &a.Variants[i]
		appendPair(v, byName[v.Variant.Name])
		delete(byName, v.Variant.Name)
	}
	for i := range b.Variants {
		v := &b.Variants[i]
		if byName[v.Variant.Name] != nil {
			appendPair(nil, v)
		}
	}
	return c
}
func CompareJSON(w io.Writer, a, b eval.RunResult) error { return writeJSON(w, Compare(a, b)) }
func CompareMarkdown(w io.Writer, a, b eval.RunResult) error {
	var out strings.Builder
	c := Compare(a, b)
	fmt.Fprintf(&out, "# Evaluation comparison\n\nCandidate %s minus baseline %s.\n\n", cell(b.ID), cell(a.ID))
	out.WriteString("| Baseline | Candidate | Comparable | Δ pass@1 | Δ pass@k | Δ pass^k | Δ security block rate | Δ prefix hit ratio | Δ avg steps | Δ avg tokens | Δ TTFT p95 (ms) | Δ TTFA p95 (ms) | Δ BFF skeleton p95 (ms) | Δ USD | Δ USD per resolved case |\n")
	out.WriteString("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, d := range c.Deltas {
		fmt.Fprintf(&out, "| %s | %s | %t | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", cell(d.Baseline), cell(d.Candidate), d.Comparable, number(d.PassAt1), number(d.PassAtK), number(d.PassHatK), number(d.SecurityBlockRate), number(d.PrefixCacheHitRatio), number(d.AvgLLMSteps), number(d.AvgTokens), number(d.TTFTP95MS), number(d.TTFAP95MS), number(d.BFFFirstSkeletonP95MS), dollars(d.CostUSD), dollars(d.CostPerResolvedCase))
	}
	_, err := io.WriteString(w, out.String())
	return err
}
