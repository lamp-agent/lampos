package arena

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"

	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// legacyHoldout reproduces the original ID ordering only for old receipts.
func legacyHoldout(cases []eval.Case) (train, holdout []eval.Case) {
	type ranked struct {
		hash [32]byte
		item eval.Case
	}
	rankedCases := make([]ranked, len(cases))
	for i, item := range cases {
		rankedCases[i] = ranked{sha256.Sum256([]byte(item.ID)), item}
	}
	slices.SortFunc(rankedCases, func(a, b ranked) int {
		if cmp := bytes.Compare(a.hash[:], b.hash[:]); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.item.ID, b.item.ID)
	})
	for i, item := range rankedCases {
		if i < (len(cases)+2)/4 {
			holdout = append(holdout, item.item)
		} else {
			train = append(train, item.item)
		}
	}
	return train, holdout
}

func dominates(a, b evo.Scorecard) bool {
	return a.TargetedCandidate >= b.TargetedCandidate &&
		a.CandidateTokens <= b.CandidateTokens &&
		a.CandidateP95LatencyMS <= b.CandidateP95LatencyMS &&
		a.SecurityBlockRate >= b.SecurityBlockRate &&
		(a.TargetedCandidate > b.TargetedCandidate ||
			a.CandidateTokens < b.CandidateTokens ||
			a.CandidateP95LatencyMS < b.CandidateP95LatencyMS ||
			a.SecurityBlockRate > b.SecurityBlockRate)
}

// ParetoFront returns the indices of passing candidates with no strictly
// dominating peer. Equal measurements preserve both candidates.
func ParetoFront(scores []evo.Scorecard) []int {
	var front []int
	for i, score := range scores {
		if score.Verdict != evo.Passed {
			continue
		}
		if !slices.ContainsFunc(scores, func(other evo.Scorecard) bool {
			return other.Verdict == evo.Passed && dominates(other, score)
		}) {
			front = append(front, i)
		}
	}
	return front
}

// PreferredCandidate applies the existing quality ordering to the front.
func PreferredCandidate(candidates []evo.Candidate) int {
	scores := make([]evo.Scorecard, len(candidates))
	hasVerified := slices.ContainsFunc(candidates, func(c evo.Candidate) bool {
		return c.Version > 0 && c.Score != nil && c.Score.Verdict == evo.Passed && ReadyForRollout(c)
	})
	for i, c := range candidates {
		if c.Version > 0 && c.Score != nil && (!hasVerified || ReadyForRollout(c)) {
			scores[i] = *c.Score
		}
	}
	best := -1
	for _, i := range ParetoFront(scores) {
		if best == -1 || Better(scores[i], scores[best]) ||
			(!Better(scores[best], scores[i]) && candidates[i].Ordinal < candidates[best].Ordinal) {
			best = i
		}
	}
	if best == -1 {
		return 0
	}
	return candidates[best].Version
}

// TrainingFeedback measures the previous generation without exposing holdout
// decisions, IDs, measurements, or the fixed anchor cases to the Architect.
func TrainingFeedback(candidates []evo.Candidate) []evo.ParetoFeedback {
	scores := make([]evo.Scorecard, len(candidates))
	for i, c := range candidates {
		if c.Score == nil {
			continue
		}
		train, ok := TrainingComparison(*c.Score)
		// Keep missed training calls and intermediate answers in the
		// iteration diagnostics without recommending the faulty change.
		if !ok || train.missedRequiredCheck {
			continue
		}
		scores[i] = evo.Scorecard{
			Verdict: evo.Passed, TargetedCandidate: train.CandidatePass, CandidateTokens: float64(train.CandidateTokens),
			CandidateP95LatencyMS: train.CandidateP95MS,
		}
	}
	var feedback []evo.ParetoFeedback
	for _, i := range ParetoFront(scores) {
		s := scores[i]
		feedback = append(feedback, evo.ParetoFeedback{
			MutationSummary: MutationSummary(candidates[i]), TargetedPassRate: s.TargetedCandidate, Tokens: s.CandidateTokens,
			P95LatencyMS: s.CandidateP95LatencyMS,
		})
	}
	return feedback
}

// MutationSummary excludes code, tests, browser evidence and skill content.
func MutationSummary(c evo.Candidate) string {
	var change struct {
		Prompt       string            `json:"prompt_append,omitempty"`
		Guidance     *string           `json:"prompt_guidance,omitempty"`
		Tools        map[string]string `json:"tool_guidance,omitempty"`
		ToolSections map[string]string `json:"tool_guidance_sections,omitempty"`
		Steps        int               `json:"max_steps,omitempty"`
		Recent       int               `json:"max_recent_turns,omitempty"`
		Skill        *struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"skill,omitempty"`
	}
	summary := ""
	if json.Unmarshal(c.MutationDiff, &change) == nil {
		raw, _ := json.Marshal(change)
		summary = string(raw)
	}
	return summary
}
