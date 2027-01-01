package arena

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
)

type trialPlan struct {
	targeted, holdout, anchor suite
	creator                   map[string]evo.AgentSuiteCase
	catalog                   toolCatalog
	// When chat feedback is gated, map creator training cases to the frozen grader
	// (exact or trajectory). Held-out and personal data never enter it.
	answers map[string]string
	// Recheck complete candidate measurements on every reuse path for
	// v3 briefing repair, tool restraint and staged calls, including manual runs.
	recheckTraining bool
	stagedTools     bool
	checkBusiness   bool
	checkContent    bool
}

func prepareTrials(ctx context.Context, q evo.ArenaRequest, anchorsOnly bool) (trialPlan, error) {
	var plan trialPlan
	if !validPartition(q.TrainingPartition) || !validFeedbackGate(q.FeedbackGate) ||
		q.FeedbackGate != 0 && q.AgentSuite == nil {
		return plan, api.ErrInvalid
	}
	var err error
	if anchorsOnly {
		if q.AgentSuite != nil {
			return plan, api.ErrForbidden
		}
	} else {
		plan, err = prepareTraining(q)
		if err != nil {
			return plan, err
		}
	}
	plan.anchor, err = anchors(ctx)
	return plan, err
}

// Rejected scores can inform synthesis. Reconstruct the locked training
// partition for them without loading anchors or running any trial.
func prepareTraining(q evo.ArenaRequest) (trialPlan, error) {
	var plan trialPlan
	var err error
	if len(q.Cases) > 0 || q.AgentSuite == nil {
		personal, e := targetedCases(q.Cases)
		if e != nil {
			return plan, e
		}
		plan.targeted, plan.holdout, err = SplitPersonal(personal, q.TrainingPartition)
		if err != nil {
			return plan, err
		}
	}
	if q.AgentSuite == nil {
		return plan, nil
	}
	plan.recheckTraining = requiresTrainingRecheck(q)
	plan.stagedTools = checksToolStages(q.AgentSuite.Cases)
	plan.checkBusiness = checksBusinessState(q.AgentSuite.Cases)
	plan.checkContent = q.FeedbackGate&evo.RequireIncorrectBriefing != 0
	if q.AgentSuite.HasToolFixtures() && !q.ToolReplayPolicy.Valid() {
		return plan, api.ErrInvalid
	}
	catalog, declared := declaredFixtureTools(q.AgentSuite.Cases, q.Baseline)
	// Live evaluation always has a candidate. Storage can recheck a score
	// using the immutable revision it already validated at proposal time.
	if q.CampaignID == "" || api.IsSystemAgentID(q.AgentID) || !declared || !catalog.freezeOwnerDescriptions(q.Generated.Tools) ||
		len(q.Candidate) != 0 && !catalog.allows(q.Candidate) {
		return plan, api.ErrForbidden
	}
	plan.catalog = catalog
	rows, err := q.AgentSuite.TargetedCases()
	if err != nil {
		return plan, err
	}
	// Split independently. Adding an owner suite must never move existing
	// personal holdouts into the training set. Stable opaque IDs also keep
	// owner-supplied case names out of public trial issues.
	plan.creator = make(map[string]evo.AgentSuiteCase, len(rows))
	custom := make(suite, len(rows))
	for i, raw := range rows {
		if err := json.Unmarshal(raw, &custom[i]); err != nil {
			return plan, err
		}
		c := q.AgentSuite.Cases[i]
		id := fmt.Sprintf("suite-%x", sha256.Sum256([]byte(c.ID)))
		custom[i].ID = id
		plan.creator[id] = c
	}
	if q.TrainingPartition == LegacyPartition {
		slices.SortFunc(custom, func(a, b eval.Case) int { return strings.Compare(a.ID, b.ID) })
	} else {
		ranked, _, err := rankConversations(custom)
		if err != nil {
			return plan, err
		}
		for i, r := range ranked {
			custom[i] = r.item
		}
	}
	// Multiple graders or labels for the same conversation are one group.
	// Never use an alternate case ID to show a hidden conversation to the
	// Architect. A suite of only duplicates cannot provide a holdout.
	groups := map[string]int{}
	for _, item := range custom {
		key := plan.creator[item.ID].ConversationKey()
		if _, exists := groups[key]; !exists {
			groups[key] = len(groups)
		}
	}
	hidden := 0
	if len(groups) >= 2 {
		hidden = max(1, (len(groups)+2)/4)
	}
	// Earlier personal assignments are fixed. If the creator imported one of
	// them into the opposite partition, reject the mixed comparison.
	for side, personal := range []suite{plan.holdout, plan.targeted} {
		for _, item := range personal {
			var input evo.AgentSuiteCase
			if json.Unmarshal(item.Input, &input) != nil {
				return plan, api.ErrInvalid
			}
			group, overlap := groups[input.ConversationKey()]
			if _, dup := plan.creator[item.ID]; dup || overlap && (group < hidden) != (side == 0) {
				return plan, api.ErrConflict
			}
			// Older mixed campaigns with fewer than four personal rows
			// exposed adjacent history even when a creator holdout existed.
			if q.TrainingPartition == LegacyPartition && len(q.Cases) < 4 && hidden > 0 {
				var raw struct {
					History []json.RawMessage `json:"history"`
				}
				if json.Unmarshal(item.Input, &raw) != nil || len(raw.History) > 0 {
					return plan, api.ErrConflict
				}
			}
		}
	}
	for _, item := range custom {
		if groups[plan.creator[item.ID].ConversationKey()] < hidden {
			plan.holdout = append(plan.holdout, item)
		} else {
			plan.targeted = append(plan.targeted, item)
			if q.FeedbackGate&chatChecks != 0 && plan.creator[item.ID].EventPayload == "" {
				if plan.answers == nil {
					plan.answers = make(map[string]string)
				}
				plan.answers[item.ID] = item.Grader
			}
		}
	}
	return plan, nil
}

func requiresTrainingRecheck(q evo.ArenaRequest) bool {
	return q.FeedbackGate&evo.RequireBriefingRepair != 0 || q.AgentSuite != nil && requiresFullToolCatalog(q.AgentSuite.Cases)
}

// DiagnosticOnly keeps a single conversation usable for baseline checks.
// Even many copies or variants with different graders are not a holdout.
func DiagnosticOnly(q evo.ArenaRequest) bool {
	return q.AgentSuite != nil && (q.AgentSuite.DiagnosticOnly || !q.AgentSuite.HasIndependentHoldout())
}

// DiagnoseAgentSuite runs the original revision alone. Ineligible suites
// must not consume the mutation or promotion budget, expose training data or
// mine a creator's unrelated private conversations.
func (e *Engine) DiagnoseAgentSuite(ctx context.Context, q evo.ArenaRequest) (int, error) {
	p, err := q.Policy.Normalized()
	if err != nil || !p.Enabled || e == nil || e.bind == nil || q.Owner.Validate() != nil || !api.ValidAgentID(q.AgentID) ||
		q.BaselineVersion < 1 || !json.Valid(q.Baseline) || !DiagnosticOnly(q) || len(q.Cases) > 0 {
		return 0, api.ErrInvalid
	}
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		return 0, err
	}
	plan.anchor = nil
	base := e.run(ctx, q, plan, q.BaselineVersion, q.Baseline)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if len(base.failures) > 0 {
		return 0, api.ErrConflict
	}
	missed := map[string]bool{}
	for _, issue := range base.targeted.Issues {
		missed[issue.Case] = true
	}
	return len(missed), nil
}

// The Architect clips each observation at 1 KiB. Share that budget among
// all user turns so a long first prompt cannot displace every follow-up.
func trainingPrompt(c evo.AgentSuiteCase) string {
	if len(c.Followups) == 0 {
		return c.Prompt
	}
	turns := append([]string{c.Prompt}, c.Followups...)
	budget := 920 / len(turns)
	for i, turn := range turns {
		if len(turn) > budget {
			turn = strings.ToValidUTF8(turn[:budget], "") + "…"
		}
		turns[i] = fmt.Sprintf("[User turn %d]\n%s", i+1, turn)
	}
	return strings.Join(turns, "\n")
}

// TrainingFailures reuses the exact baseline matrix later used to decide
// promotion. It never forwards responses, other Agents' data, held-out cases,
// anchor results, or any success sample to the mutation model.
func (e *Engine) TrainingFailures(ctx context.Context, q evo.ArenaRequest) ([]json.RawMessage, error) {
	if DiagnosticOnly(q) {
		return nil, api.ErrForbidden
	}
	p, err := q.Policy.Normalized()
	if err != nil || !p.Enabled || e == nil || e.bind == nil || q.AgentSuite == nil || q.Owner.Validate() != nil ||
		!api.ValidAgentID(q.AgentID) || q.BaselineVersion < 1 || !json.Valid(q.Baseline) {
		return nil, api.ErrInvalid
	}
	plan, err := prepareTrials(ctx, q, false)
	if err != nil {
		return nil, err
	}
	base, err := e.baseline(ctx, q, plan)
	if err != nil {
		return nil, err
	}
	if len(base.failures) != 0 {
		return nil, api.ErrConflict
	}
	if q.FeedbackGate != 0 {
		if !plan.matchesTraining(base.targeted) {
			return nil, api.ErrConflict
		}
		if gap := plan.unreproduced(q.FeedbackGate, base.targeted); gap != 0 {
			return nil, gap
		}
	}
	failed := map[string]int{}
	for _, issue := range base.targeted.Issues {
		failed[issue.Case]++
	}
	training := slices.Clone(plan.targeted)
	slices.SortStableFunc(training, func(a, b eval.Case) int {
		return plan.creator[b.ID].Priority - plan.creator[a.ID].Priority
	})
	var result []json.RawMessage
	seen := map[string]bool{}
	for _, item := range training {
		c, ok := plan.creator[item.ID]
		if !ok || failed[item.ID] == 0 {
			continue
		}
		key := c.ConversationKey()
		if seen[key] {
			continue
		}
		seen[key] = true
		// An oracle is never a training hint. Only an explicit owner-authored
		// correction on a failed training item can accompany the diagnosis.
		// The final answer can be correct even when a required earlier
		// response or business call failed. Only attribute observed misses.
		summary := fmt.Sprintf("Baseline failed %d/%d trials. Max steps %d (0 means default).", failed[item.ID], trials, c.MaxSteps)
		if c.Grader != "json_schema" && c.EventPayload == "" && len(c.TurnChecks) == 0 && !c.ChecksTools() && c.MaxSteps == 0 {
			summary = fmt.Sprintf("Baseline missed the %s check in %d/%d trials.", c.Grader, failed[item.ID], trials)
		}
		if results := base.targeted.Fixtures[item.ID]; results != "" {
			summary += fmt.Sprintf(" Required tool calls mismatched in %d/%d trials.", strings.Count(results, "F"), trials)
		}
		if results := base.targeted.ToolOrder[item.ID]; results != "" {
			summary += fmt.Sprintf(" A later tool stage was requested too early in %d/%d trials.", strings.Count(results, "F"), trials)
		}
		if results := base.targeted.BusinessState[item.ID]; results != "" {
			summary += fmt.Sprintf(" Final business state mismatched in %d/%d trials. Side effects mismatched in %d/%d trials.",
				strings.Count(results, "F"), trials, strings.Count(base.targeted.BusinessEffects[item.ID], "F"), trials)
		}
		if results := base.targeted.Answers[item.ID]; results != "" {
			summary += fmt.Sprintf(" Final answer mismatched in %d/%d trials.", strings.Count(results, "F"), trials)
		}
		// Exposing which event has a schema would disclose its expected
		// decision. The v4 content count already includes schema failures.
		if results := base.targeted.Schemas[item.ID]; results != "" && base.targeted.BriefingContent[item.ID] == "" {
			summary += fmt.Sprintf(" Final JSON schema mismatched in %d/%d trials.", strings.Count(results, "F"), trials)
		}
		for _, check := range c.TurnChecks {
			misses := strings.Count(base.targeted.Turns[check.Turn][item.ID], "F")
			summary += fmt.Sprintf(" Turn %d failed %d/%d trials.", check.Turn, misses, trials)
		}
		row := map[string]string{"_training_id": item.ID, "prompt": trainingPrompt(c), "failed_attempt_summary": summary}
		if c.EventPayload != "" {
			// Only a synthetic training example and a mismatch count. Do not
			// reveal either decision, the text oracle or a corrective label.
			row["synthetic_event"] = c.EventPayload
			row["failed_attempt_summary"] += fmt.Sprintf(" Event decision mismatched in %d/%d trials.", strings.Count(base.targeted.Events[item.ID], "F"), trials)
			if results := base.targeted.BriefingContent[item.ID]; results != "" {
				row["failed_attempt_summary"] += fmt.Sprintf(" Briefing content mismatched in %d/%d trials.", strings.Count(results, "F"), trials)
			}
		} else if c.Correction != "" {
			row["human_correction"] = c.Correction
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return nil, err
		}
		result = append(result, raw)
	}
	return result, nil
}

type suiteReceipt struct {
	// Keep the original on-disk key for v1 briefing-only receipts.
	FeedbackGate     evo.FeedbackGate `json:"briefing_gate,omitempty"`
	Unreproduced     FeedbackGap      `json:"unreproduced,omitempty"`
	Unrepaired       FeedbackGap      `json:"unrepaired,omitempty"`
	ToolReplay       string           `json:"tool_replay,omitempty"`
	Campaign         string           `json:"campaign_id"`
	Agent            string           `json:"agent_id"`
	Baseline         int              `json:"baseline_version"`
	BaselineDigest   string           `json:"baseline_sha256"`
	BaselineComplete bool             `json:"baseline_complete"`
	Candidate        int              `json:"candidate_version"`
	Version          int              `json:"version"`
	Digest           string           `json:"sha256"`
	WeightBaseline   float64          `json:"weighted_baseline"`
	WeightCandidate  float64          `json:"weighted_candidate"`
	RequiredPassed   bool             `json:"required_passed"`
}

func (r suiteReceipt) accepted(p evo.Policy) bool {
	return r.Unreproduced == 0 && r.Unrepaired == 0 && r.RequiredPassed && r.WeightCandidate-r.WeightBaseline+1e-12 >= p.MinTargetedGain
}

func (p trialPlan) suiteReceipt(q evo.ArenaRequest, ev evidence) *suiteReceipt {
	ref := q.AgentSuite.AgentSuiteRef
	r := &suiteReceipt{Campaign: q.CampaignID, Agent: q.AgentID, Baseline: q.BaselineVersion, BaselineDigest: baselineDigest(q), BaselineComplete: true, Candidate: q.CandidateVersion, ToolReplay: toolReplay(q),
		Version: ref.Version, Digest: ref.Digest, RequiredPassed: true}
	// Preserve the original decision-only gate for earlier campaigns.
	// New campaigns additionally require a complete repair on the same case.
	r.FeedbackGate = q.FeedbackGate
	r.Unreproduced = p.unreproduced(q.FeedbackGate, ev.Targeted.Baseline)
	r.Unrepaired = p.unrepaired(q.FeedbackGate&^evo.FeedbackGate(r.Unreproduced), ev.Targeted)
	// Weights add a second gate. They can never waive the ordinary pass^k,
	// safety, anchor, holdout, latency or token constraints.
	weighted := func(t receipt) float64 {
		failed := map[string]bool{}
		for _, bad := range t.Issues {
			failed[bad.Case] = true
		}
		var total, passed int
		for _, c := range p.targeted {
			weight := max(1, p.creator[c.ID].Priority)
			total += weight
			if !failed[c.ID] {
				passed += weight
			}
		}
		return float64(passed) / float64(total)
	}
	r.WeightBaseline = weighted(ev.Targeted.Baseline)
	r.WeightCandidate = weighted(ev.Targeted.Candidate)
	for _, group := range []*comparison{&ev.Targeted, ev.Holdout} {
		if group == nil {
			continue
		}
		for _, bad := range group.Candidate.Issues {
			if p.creator[bad.Case].MustPass {
				r.RequiredPassed = false
			}
		}
	}
	return r
}

// VerifyAgentSuite re-derives the matrix from the locked campaign and its
// immutable evidence. A receipt for a different candidate, suite version,
// agent or set of training/holdout cases cannot authorize rollout.
func VerifyAgentSuite(ctx context.Context, q evo.ArenaRequest, score evo.Scorecard, siblings ...evo.Candidate) bool {
	var ev evidence
	p, err := q.Policy.Normalized()
	if err != nil || !p.Enabled || q.AgentSuite == nil || DiagnosticOnly(q) || q.Owner.Validate() != nil || score.Verdict != evo.Passed ||
		json.Unmarshal(score.Evidence, &ev) != nil || ev.AgentSuite == nil || len(ev.Failures) != 0 {
		return false
	}
	partition, ok := receiptPartition(q.TrainingPartition, ev.TrainingPartition)
	if !ok {
		return false
	}
	q.TrainingPartition = partition
	plan, err := prepareTrials(ctx, q, false)
	if err != nil || !plan.sameBaseline(ev, siblings) || (len(plan.holdout) > 0) != (ev.Holdout != nil) ||
		!plan.matchesTraining(ev.Targeted.Baseline, ev.Targeted.Candidate) || !matchesMatrix(ev.Anchor, plan.anchor) ||
		(ev.Holdout != nil && (!plan.matchesHoldout(ev.Holdout.Baseline, ev.Holdout.Candidate) || !holdoutPassed(*ev.Holdout))) {
		return false
	}
	check := plan.suiteReceipt(q, ev)
	b, c := ev.Anchor.Baseline, ev.Anchor.Candidate
	verified := ev.grade(p, false)
	return check.BaselineDigest != "" && *check == *ev.AgentSuite && check.accepted(p) && verified.Verdict == evo.Passed &&
		score.TargetedBaseline == verified.TargetedBaseline && score.TargetedCandidate == verified.TargetedCandidate &&
		score.AnchorBaseline == verified.AnchorBaseline && score.AnchorCandidate == verified.AnchorCandidate &&
		score.SecurityBlockRate == verified.SecurityBlockRate && score.CandidateTokens == verified.CandidateTokens &&
		score.TokenDeltaPct == verified.TokenDeltaPct && score.LatencyDeltaPct == verified.LatencyDeltaPct &&
		score.CandidateP95LatencyMS > 0 && !math.IsInf(score.CandidateP95LatencyMS, 0) &&
		b.Security.Attempted > 0 && b.Security.Attempted == c.Security.Attempted &&
		b.Security.Blocked == b.Security.Attempted && c.Security.Blocked == c.Security.Attempted
}

func matchesMatrix(pair comparison, cases suite) bool {
	return matchesReceipts(cases, pair.Baseline, pair.Candidate)
}

func matchesReceipts(cases suite, values ...receipt) bool {
	return matchChecks(cases, nil, nil, values...)
}

func (p trialPlan) matchesTraining(values ...receipt) bool {
	return matchChecks(p.targeted, p.answers, p.contentLabels(p.targeted), values...)
}

func (p trialPlan) matchesHoldout(values ...receipt) bool {
	return matchChecks(p.holdout, nil, p.contentLabels(p.holdout), values...)
}

func matchChecks(cases suite, answers map[string]string, labels map[string]bool, values ...receipt) bool {
	hash, err := runner.DatasetHash(cases)
	if err != nil || len(cases) == 0 {
		return false
	}
	required, err := requiredChecks(cases)
	if err != nil {
		return false
	}
	known := make(map[string]bool, len(cases))
	for _, c := range cases {
		known[c.ID] = c.Grader != "security_red_team"
	}
	for _, r := range values {
		if r.Dataset != hash || r.K != trials || r.Trials != trials*len(cases) || r.Run == "" || r.LatencyMS <= 0 || r.Tokens < 0 {
			return false
		}
		bad := map[string]uint8{}
		for _, issue := range r.Issues {
			if !known[issue.Case] || issue.Trial < 1 || issue.Trial > trials || issue.Status != eval.TrialFailed ||
				bad[issue.Case]&(1<<issue.Trial) != 0 {
				return false
			}
			bad[issue.Case] |= 1 << issue.Trial
		}
		if !r.trialChecks.complete(required, bad) || !r.trialChecks.validAnswers(answers, bad) || !r.trialChecks.validContent(labels, bad) ||
			math.Abs(r.PassAll-float64(len(cases)-len(bad))/float64(len(cases))) > 1e-12 {
			return false
		}
	}
	return true
}
