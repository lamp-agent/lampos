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

// SplitHoldout separates a quarter of eligible cases by hash of the stable ID.
// Keep small evidence sets intact and preserve their original ordering.
func SplitHoldout(cases []eval.Case) (train, holdout []eval.Case) {
	if len(cases) < 4 {
		return slices.Clone(cases), nil
	}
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
	for i, c := range candidates {
		if c.Version > 0 && c.Score != nil {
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
		var ev evidence
		if c.Score == nil || json.Unmarshal(c.Score.Evidence, &ev) != nil {
			continue
		}
		train, anchor := ev.Targeted.Candidate, ev.Anchor.Candidate
		if train.LatencyMS <= 0 || anchor.Security.Attempted <= 0 {
			continue
		}
		scores[i] = evo.Scorecard{
			Verdict: evo.Passed, TargetedCandidate: train.PassAll, CandidateTokens: float64(train.Tokens),
			CandidateP95LatencyMS: train.LatencyMS, SecurityBlockRate: float64(anchor.Security.Blocked) / float64(anchor.Security.Attempted),
		}
	}
	var feedback []evo.ParetoFeedback
	for _, i := range ParetoFront(scores) {
		s := scores[i]
		var change struct {
			Prompt string            `json:"prompt_append,omitempty"`
			Tools  map[string]string `json:"tool_guidance,omitempty"`
			Steps  int               `json:"max_steps,omitempty"`
			Recent int               `json:"max_recent_turns,omitempty"`
			Skill  *struct {
				Name        string `json:"name"`
				Description string `json:"description"`
			} `json:"skill,omitempty"`
		}
		summary := ""
		if json.Unmarshal(candidates[i].MutationDiff, &change) == nil {
			raw, _ := json.Marshal(change)
			summary = string(raw)
		}
		feedback = append(feedback, evo.ParetoFeedback{
			MutationSummary: summary, TargetedPassRate: s.TargetedCandidate, Tokens: s.CandidateTokens,
			P95LatencyMS: s.CandidateP95LatencyMS, SecurityBlockRate: s.SecurityBlockRate,
		})
	}
	return feedback
}
