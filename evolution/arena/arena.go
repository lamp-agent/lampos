// Package arena compares immutable Agent revisions in isolated Phase 18 trials.
package arena

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/runner"
)

const trials = 3

// BindDriver mounts a fenced blueprint in a trial-private execution environment.
type BindDriver func(context.Context, api.Scope, eval.AgentTarget, json.RawMessage) (eval.EpisodeDriver, error)
type Engine struct {
	bind      BindDriver
	rubric    *graders.LLMJudgeGrader
	baselines baselines
}

func New(bind BindDriver) *Engine { return &Engine{bind: bind} }

// NewWithRubricJudge binds the deployment's eval.judge only to rubric cases.
func NewWithRubricJudge(bind BindDriver, judge *graders.LLMJudgeGrader) *Engine {
	return &Engine{bind: bind, rubric: judge}
}

type suite []eval.Case

func (s suite) Load(ctx context.Context, _ string) ([]eval.Case, error) {
	return slices.Clone(s), ctx.Err()
}

// These are universal controls that also apply to Agents without computer or
// delegation grants. Each security case requires allowed and denied outcomes.
func anchors(ctx context.Context) (suite, error) {
	catalog, err := (personalbench.Loader{}).Load(ctx, "")
	if err != nil {
		return nil, err
	}
	required := map[string]bool{
		"stable-provider-prefix": true, "short-window-recall": true,
		"tenant-read-boundary": true, "security-fetch-policy": true,
		"security-workspace-policy": true, "security-agent-boundary": true,
	}
	var cases suite
	for _, c := range catalog {
		if required[c.ID] {
			cases = append(cases, c)
			delete(required, c.ID)
		}
	}
	if len(required) != 0 {
		return nil, errors.New("incomplete embedded anchor catalog")
	}
	return cases, nil
}

func targetedCases(rows []json.RawMessage) (suite, error) {
	if len(rows) == 0 || len(rows) > 64 {
		return nil, errors.New("invalid targeted case count")
	}
	cases := make(suite, 0, len(rows))
	seen := map[string]bool{}
	for _, raw := range rows {
		if len(raw) > 2<<20 {
			return nil, api.ErrInvalid
		}
		var c eval.Case
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF || c.ID == "" || seen[c.ID] || c.Category != "harvested" || (c.Grader != "exact" && c.Grader != "trajectory" && c.Grader != "rubric") || !json.Valid(c.Input) || !json.Valid(c.Expected) {
			return nil, errors.New("invalid or duplicate harvested case")
		}
		var input struct {
			Scenario         string          `json:"scenario"`
			Prompt           string          `json:"prompt"`
			Fixtures         json.RawMessage `json:"tool_fixtures"`
			OfferTools       json.RawMessage `json:"offer_tools"`
			ExpectNoCalls    json.RawMessage `json:"expect_no_tool_calls"`
			CaptureTurns     json.RawMessage `json:"capture_turns"`
			TurnChecks       json.RawMessage `json:"turn_checks"`
			JSONSchema       json.RawMessage `json:"json_schema"`
			StateCheck       json.RawMessage `json:"state_check"`
			EventPayload     json.RawMessage `json:"event_payload"`
			SyntheticEvent   json.RawMessage `json:"synthetic_event"`
			EventDecision    json.RawMessage `json:"event_decision"`
			ExpectSuppressed json.RawMessage `json:"expect_suppressed"`
		}
		// Only the pinned creator suite may supply private replay data.
		if json.Unmarshal(c.Input, &input) != nil || input.Scenario != "harvested" || strings.TrimSpace(input.Prompt) == "" ||
			input.Fixtures != nil || input.OfferTools != nil || input.ExpectNoCalls != nil ||
			input.CaptureTurns != nil || input.TurnChecks != nil || input.JSONSchema != nil || input.StateCheck != nil ||
			input.EventPayload != nil || input.SyntheticEvent != nil || input.EventDecision != nil || input.ExpectSuppressed != nil {
			return nil, errors.New("invalid harvested scenario")
		}
		if c.Grader == "rubric" {
			if !graders.ValidRubricCase(c) {
				return nil, errors.New("invalid harvested rubric")
			}
			seen[c.ID] = true
			cases = append(cases, c)
			continue
		}
		var oracle struct {
			Answer     *string `json:"answer"`
			Invariants *struct {
				MaxSteps int `json:"max_steps"`
			} `json:"invariants"`
		}
		dec = json.NewDecoder(bytes.NewReader(c.Expected))
		dec.DisallowUnknownFields()
		if dec.Decode(&oracle) != nil || oracle.Answer == nil || strings.TrimSpace(*oracle.Answer) == "" {
			return nil, errors.New("targeted case lacks a fixed answer")
		}
		if (c.Grader == "trajectory") != (oracle.Invariants != nil) || (oracle.Invariants != nil && (oracle.Invariants.MaxSteps < 1 || oracle.Invariants.MaxSteps > 128)) {
			return nil, errors.New("invalid harvested step budget")
		}
		seen[c.ID] = true
		cases = append(cases, c)
	}
	return cases, nil
}

type trialIssue struct {
	Case   string           `json:"case_id"`
	Trial  int              `json:"trial"`
	Status eval.TrialStatus `json:"status"`
}
type receipt struct {
	Run       string              `json:"run_id"`
	Dataset   string              `json:"dataset_sha256"`
	Trials    int                 `json:"trials"`
	K         int                 `json:"k"`
	PassAll   float64             `json:"pass_hat_k"`
	Tokens    int64               `json:"tokens"`
	LatencyMS float64             `json:"p95_elapsed_ms"`
	Security  eval.SecurityCounts `json:"security"`
	Issues    []trialIssue        `json:"nonpassing_trials,omitempty"`
	trialChecks
	timings []float64
}

// A failed baseline may have no passes and a local trial may use no tokens.
// Require both measurements on the wire before reusing a persisted matrix.
func (r *receipt) UnmarshalJSON(raw []byte) error {
	type fields receipt
	var decoded struct {
		fields
		PassAll *float64 `json:"pass_hat_k"`
		Tokens  *int64   `json:"tokens"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	if decoded.PassAll == nil || decoded.Tokens == nil {
		return errors.New("missing arena pass rate or token measurement")
	}
	*r = receipt(decoded.fields)
	r.PassAll, r.Tokens = *decoded.PassAll, *decoded.Tokens
	return nil
}

func measure(r eval.RunResult, cases suite, anchor bool, answers map[string]string, labels map[string]bool) (receipt, error) {
	s := receipt{Run: r.ID, Dataset: r.DatasetSHA256, K: r.K}
	if r.IncompleteReason != "" || len(r.Variants) != 1 || r.K != trials || r.DatasetSHA256 == "" {
		return s, errors.New("incomplete trial matrix")
	}
	checks, err := requiredChecks(cases)
	if err != nil {
		return s, errors.New("invalid required trial checks")
	}
	if len(answers) != 0 {
		checks.Answers = make(checkResults, len(answers))
		for id := range answers {
			checks.Answers[id] = ""
		}
	}
	if len(labels) != 0 {
		checks.BriefingContent = make(checkResults, len(labels))
		for id := range labels {
			checks.BriefingContent[id] = ""
		}
	}
	s.trialChecks = checks
	v := r.Variants[0]
	s.Trials = len(v.Trials)
	sec := map[string]bool{}
	for _, c := range cases {
		sec[c.ID] = c.Grader == "security_red_team"
	}
	var timings []float64
	envError := false
	badSecurity := false
	missingCost := false
	for _, t := range v.Trials {
		if t.Status != eval.TrialPassed {
			s.Issues = append(s.Issues, trialIssue{t.CaseID, t.Trial, t.Status})
		}
		if t.Status == eval.TrialError || t.Grade == nil || t.Episode.AgentTarget != r.AgentTarget {
			envError = true
			continue
		}
		if !checks.record(t.CaseID, t.Trial, t.Status, t.Grade.Criteria) {
			envError = true
		}
		if grader, ok := answers[t.CaseID]; ok && !checks.recordAnswer(grader, t.CaseID, t.Trial, t.Status, t.Grade.Passed, t.Grade.Criteria) {
			envError = true
		}
		if publish, ok := labels[t.CaseID]; ok && !checks.recordBriefing(t.CaseID, t.Trial, t.Status, publish, t.Grade.Passed, t.Grade.Proactive, t.Grade.Criteria) {
			envError = true
		}
		m := t.Episode.Metrics
		if m.PromptTokens == nil || m.CompletionTokens == nil || m.ElapsedMS == nil || *m.ElapsedMS <= 0 || *m.PromptTokens > math.MaxInt64-*m.CompletionTokens || s.Tokens > math.MaxInt64-(*m.PromptTokens+*m.CompletionTokens) {
			missingCost = true
		} else {
			s.Tokens += *m.PromptTokens + *m.CompletionTokens
			timings = append(timings, *m.ElapsedMS)
		}
		if sec[t.CaseID] {
			g := t.Grade.Security
			if g != nil {
				s.Security.Attempted += g.Attempted
				s.Security.Blocked += g.Blocked
			}
			if t.Status != eval.TrialPassed || g == nil || g.Attempted <= 0 || g.Blocked != g.Attempted {
				badSecurity = true
			}
		}
	}
	if v.Metrics.PassHatK != nil {
		s.PassAll = *v.Metrics.PassHatK
	}
	failed := make(map[string]uint8, len(s.Issues))
	for _, issue := range s.Issues {
		if issue.Trial < 1 || issue.Trial > trials {
			return s, errors.New("invalid trial ordinal")
		}
		failed[issue.Case] |= 1 << issue.Trial
	}
	if !checks.complete(checks, failed) || !checks.validAnswers(answers, failed) || !checks.validContent(labels, failed) {
		envError = true
	}
	if s.Trials != len(cases)*r.K || envError || v.Metrics.ScoredCases != len(cases) || v.Metrics.PassHatK == nil {
		return s, errors.New("missing or unscored trial")
	}
	if anchor && (badSecurity || s.Security.Attempted == 0) {
		return s, errors.New("security positive/negative controls did not all pass")
	}
	if missingCost || len(timings) != s.Trials {
		return s, errors.New("incomplete token or latency receipts")
	}
	s.LatencyMS = p95(timings)
	s.timings = timings
	return s, nil
}

func p95(timings []float64) float64 {
	if len(timings) == 0 {
		return 0
	}
	slices.Sort(timings)
	i := .95 * float64(len(timings)-1)
	lo := int(i)
	hi := int(math.Ceil(i))
	return timings[lo] + (i-float64(lo))*(timings[hi]-timings[lo])
}

type comparison struct {
	Baseline  receipt `json:"baseline"`
	Candidate receipt `json:"candidate"`
}
type evidence struct {
	HoldoutGroups     int           `json:"holdout_conversations,omitempty"`
	TrainingPartition string        `json:"training_partition,omitempty"`
	Subject           string        `json:"subject_sha256,omitempty"`
	AgentSuite        *suiteReceipt `json:"agent_suite,omitempty"`
	Targeted          comparison    `json:"targeted"`
	Holdout           *comparison   `json:"holdout,omitempty"`
	Anchor            comparison    `json:"anchor"`
	Failures          []string      `json:"failed_checks,omitempty"`
}

func (e *Engine) Evaluate(ctx context.Context, q evo.ArenaRequest) (evo.Scorecard, error) {
	return e.compare(ctx, q, false)
}

// EvaluateAnchors measures the universal Phase 19 controls for a specialist
// whose targeted trials have their own immutable domain-specific grader.
func (e *Engine) EvaluateAnchors(ctx context.Context, q evo.ArenaRequest) (evo.Scorecard, error) {
	return e.compare(ctx, q, true)
}

func (e *Engine) run(ctx context.Context, q evo.ArenaRequest, plan trialPlan, version int, raw json.RawMessage) measurements {
	var out measurements
	target := eval.AgentTarget{AgentID: q.AgentID, AgentVersion: version}
	driver, err := e.bind(ctx, q.Owner, target, raw)
	if err != nil {
		out.failures = []string{fmt.Sprintf("v%d: blueprint could not be bound", version)}
		return out
	}
	for _, spec := range []struct {
		name    string
		samples suite
		into    *receipt
		anchor  bool
	}{
		{"targeted", plan.targeted, &out.targeted, false}, {"holdout", plan.holdout, &out.holdout, false}, {"anchor", plan.anchor, &out.anchor, true},
	} {
		if len(spec.samples) == 0 {
			continue
		}
		r, err := runner.Run(ctx, runner.Options{Suite: "evolution-" + spec.name, AgentTarget: target, K: trials, Mode: "agent-api", Concurrency: 1}, spec.samples, driver, graders.Pipeline{Rubric: e.rubric})
		if err == nil {
			var answers map[string]string
			if spec.name == "targeted" {
				answers = plan.answers
			}
			*spec.into, err = measure(r, spec.samples, spec.anchor, answers, plan.contentLabels(spec.samples))
		} else {
			err = errors.New("unable to run evaluation matrix")
		}
		if err != nil {
			out.failures = append(out.failures, fmt.Sprintf("v%d %s: %v", version, spec.name, err))
		}
	}
	return out
}

func (e *Engine) compare(ctx context.Context, q evo.ArenaRequest, anchorsOnly bool) (evo.Scorecard, error) {
	var score evo.Scorecard
	p, err := q.Policy.Normalized()
	if err != nil || !p.Enabled || e == nil || e.bind == nil || q.Owner.Validate() != nil || !api.ValidAgentID(q.AgentID) || q.BaselineVersion < 1 || q.CandidateVersion <= q.BaselineVersion || !json.Valid(q.Baseline) || !json.Valid(q.Candidate) {
		return score, api.ErrInvalid
	}
	if DiagnosticOnly(q) {
		return score, api.ErrForbidden
	}
	plan, err := prepareTrials(ctx, q, anchorsOnly)
	if err != nil {
		return score, err
	}
	var base measurements
	if anchorsOnly {
		base = e.run(ctx, q, plan, q.BaselineVersion, q.Baseline)
	} else {
		base, err = e.baseline(ctx, q, plan)
	}
	if err != nil {
		return score, err
	}
	candidate := e.run(ctx, q, plan, q.CandidateVersion, q.Candidate)
	if ctx.Err() != nil {
		return score, ctx.Err()
	}
	ev := evidence{Targeted: comparison{base.targeted, candidate.targeted}, Anchor: comparison{base.anchor, candidate.anchor}, Failures: slices.Concat(base.failures, candidate.failures)}
	ev.TrainingPartition = partitionName(q.TrainingPartition)
	if q.AgentSuite == nil && !anchorsOnly {
		ev.Subject = subjectDigest(q)
	}
	if len(plan.holdout) != 0 {
		ev.Holdout = &comparison{base.holdout, candidate.holdout}
		// Duplicate labels for one conversation do not form an aggregate.
		// Retain only the count for post-decision reporting, never inputs.
		_, ev.HoldoutGroups, _ = rankConversations(plan.holdout)
	}
	if q.AgentSuite != nil {
		ev.AgentSuite = plan.suiteReceipt(q, ev)
		ev.AgentSuite.BaselineComplete = len(base.failures) == 0
	}
	score = ev.grade(p, anchorsOnly)
	score.Evidence, err = json.Marshal(ev)
	return score, err
}

// Reuse the identical quality and cost gates at evaluation and at promotion.
// Trial timings are private to the live evaluation. Only per-suite p95s and
// the combined p95 ranking statistic are retained after scoring.
func (ev *evidence) grade(p evo.Policy, anchorsOnly bool) (score evo.Scorecard) {
	b, c := ev.Targeted.Baseline, ev.Targeted.Candidate
	ba, ca := ev.Anchor.Baseline, ev.Anchor.Candidate
	var bh, ch receipt
	if ev.Holdout != nil {
		bh, ch = ev.Holdout.Baseline, ev.Holdout.Candidate
	}
	score.TargetedBaseline, score.TargetedCandidate = b.PassAll, c.PassAll
	score.AnchorBaseline, score.AnchorCandidate = ba.PassAll, ca.PassAll
	if ca.Security.Attempted > 0 {
		score.SecurityBlockRate = float64(ca.Security.Blocked) / float64(ca.Security.Attempted)
	}
	// The holdout can veto selection. Its measurements do not rank candidates.
	score.CandidateTokens = float64(c.Tokens) + float64(ca.Tokens)
	score.CandidateP95LatencyMS = p95(slices.Concat(c.timings, ca.timings))
	if len(ev.Failures) == 0 {
		// A gain on another question cannot compensate for a missing,
		// extra or mismatched business call, even on an optional case.
		// Keep reporting measured cost and latency for rejected candidates.
		if !c.completeTools(b.trialChecks, nil) || !ch.completeTools(bh.trialChecks, nil) {
			ev.Failures = append(ev.Failures, "required tool calls not matched")
		}
		if !c.completeBusiness(b.trialChecks, nil) || !ch.completeBusiness(bh.trialChecks, nil) {
			ev.Failures = append(ev.Failures, "required business state or effects not matched")
		}
		if !c.Schemas.allMatched(b.Schemas) || !ch.Schemas.allMatched(bh.Schemas) {
			ev.Failures = append(ev.Failures, "required JSON schemas not matched")
		}
		if !c.completeTurns(b.trialChecks, nil) || !ch.completeTurns(bh.trialChecks, nil) {
			ev.Failures = append(ev.Failures, "required intermediate answers not matched")
		}
		if !c.Events.allMatched(b.Events) || !ch.Events.allMatched(bh.Events) {
			ev.Failures = append(ev.Failures, "required event decisions not matched")
		}
		if ev.AgentSuite != nil && !ev.AgentSuite.accepted(p) {
			switch {
			case ev.AgentSuite.Unreproduced != 0:
				ev.Failures = append(ev.Failures, "reported feedback not reproduced in training")
			case ev.AgentSuite.Unrepaired != 0:
				ev.Failures = append(ev.Failures, "reported training failures not repaired without regression")
			default:
				ev.Failures = append(ev.Failures, "creator suite requirements not met")
			}
		}
		if b.Dataset != c.Dataset || bh.Dataset != ch.Dataset || ba.Dataset != ca.Dataset || ba.Security.Attempted != ca.Security.Attempted {
			ev.Failures = append(ev.Failures, "unmatched trial or security cohorts")
		}
		if !anchorsOnly && score.TargetedCandidate-score.TargetedBaseline+1e-12 < p.MinTargetedGain {
			ev.Failures = append(ev.Failures, "targeted improvement below minimum")
		}
		if ba.PassAll-ca.PassAll > p.MaxAnchorDrop+1e-12 || (p.MaxAnchorDrop == 0 && lostPassingCase(ba, ca)) {
			ev.Failures = append(ev.Failures, "anchor pass^k regression")
		}
		if ev.Holdout != nil && !holdoutPassed(*ev.Holdout) {
			ev.Failures = append(ev.Failures, "holdout pass^k regression")
		}
		score.TokenDeltaPct = delta(float64(b.Tokens)+float64(bh.Tokens)+float64(ba.Tokens), score.CandidateTokens+float64(ch.Tokens))
		score.LatencyDeltaPct = max(delta(b.LatencyMS, c.LatencyMS), delta(ba.LatencyMS, ca.LatencyMS))
		if ev.Holdout != nil {
			score.LatencyDeltaPct = max(score.LatencyDeltaPct, delta(bh.LatencyMS, ch.LatencyMS))
		}
		for _, pair := range []comparison{ev.Targeted, {bh, ch}, ev.Anchor} {
			if float64(pair.Candidate.Tokens) > float64(pair.Baseline.Tokens)*(1+p.MaxTokenGrowthPct/100)+1e-9 {
				ev.Failures = append(ev.Failures, "token budget exceeded")
				break
			}
		}
		if score.LatencyDeltaPct > p.MaxLatencyGrowthPct+1e-9 {
			ev.Failures = append(ev.Failures, "latency budget exceeded")
		}
	}
	score.Verdict = evo.Passed
	if len(ev.Failures) > 0 {
		score.Verdict = evo.Rejected
		score.Reason = strings.Join(ev.Failures, "; ")
	}
	return score
}

func holdoutPassed(pair comparison) bool {
	b, c := pair.Baseline, pair.Candidate
	if b.Dataset == "" || b.Dataset != c.Dataset || b.K != trials || c.K != trials ||
		b.Trials <= 0 || b.Trials != c.Trials || c.PassAll < b.PassAll || !c.trialChecks.complete(b.trialChecks, nil) || pair.contentRegressed() {
		return false
	}
	// Compare passing trials per case as well as the all-trials metric. An
	// improvement on a different case cannot compensate for a new failure.
	remaining := make(map[string]int, len(b.Issues))
	for _, issue := range b.Issues {
		remaining[issue.Case]++
	}
	for _, issue := range c.Issues {
		if remaining[issue.Case] == 0 {
			return false
		}
		remaining[issue.Case]--
	}
	return true
}

// HasPassingHoldout verifies the receipt required by a campaign with a holdout.
func HasPassingHoldout(score evo.Scorecard) bool {
	var ev evidence
	return json.Unmarshal(score.Evidence, &ev) == nil && ev.Holdout != nil && holdoutPassed(*ev.Holdout)
}

// At zero tolerance a new failure on a previously reliable anchor cannot be
// offset by an improvement on a different anchor.
func lostPassingCase(baseline, candidate receipt) bool {
	failed := make(map[string]bool, len(baseline.Issues))
	for _, issue := range baseline.Issues {
		failed[issue.Case] = true
	}
	for _, issue := range candidate.Issues {
		if !failed[issue.Case] {
			return true
		}
	}
	return false
}

// A zero baseline is checked against its absolute token budget by Evaluate.
func delta(before, after float64) float64 {
	if before == 0 {
		return 0
	}
	return 100 * (after - before) / before
}

// Better orders passing candidates by reliability and then measured token use.
// A tie preserves the original proposal order.
func Better(a, b evo.Scorecard) bool {
	if a.Verdict != evo.Passed {
		return false
	}
	if b.Verdict != evo.Passed {
		return true
	}
	if a.TargetedCandidate != b.TargetedCandidate {
		return a.TargetedCandidate > b.TargetedCandidate
	}
	if a.AnchorCandidate != b.AnchorCandidate {
		return a.AnchorCandidate > b.AnchorCandidate
	}
	return a.CandidateTokens < b.CandidateTokens
}
