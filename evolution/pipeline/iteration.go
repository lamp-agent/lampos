package pipeline

import (
	"slices"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
)

// Earlier campaigns may have stored prose, grader errors and combined gate
// reasons. Only static, pre-evaluation mutation checks may become advice.
func staticRejection(code string) string {
	switch code {
	case "mutation_outside_allowlist", "empty_mutation", "mutation_target_not_allowed",
		"ambiguous_guidance_section", "invalid_prompt_append", "invalid_prompt_guidance", "unchanged_prompt_guidance",
		"prompt_growth_exceeded", "remote_tool_not_allowed", "tool_description_too_long",
		"invalid_tool_guidance", "unchanged_tool_guidance",
		"missing_harness_limits", "harness_limit_not_narrowed",
		"invalid_skill_document", "invalid_skill_script_specification", "skill_script_outside_parent_grant",
		"unknown_local_transform", "invalid_skill_script", "invalid_skill_test_cases",
		"skill_verifier_unavailable", "skill_verification_failed", "skill_grant_unavailable",
		"unchanged_skill", "duplicate_candidate":
		return code
	}
	return ""
}

func staticRejections(history []string) []string {
	var reasons []string
	for _, v := range history {
		if code := staticRejection(v); code != "" && !slices.Contains(reasons, code) {
			reasons = append(reasons, code)
		}
	}
	return reasons
}

func iterationFeedback(candidates []wire.Candidate, ids []string) []wire.TrainingFeedback {
	var items []wire.TrainingFeedback
	for _, c := range candidates {
		item := wire.TrainingFeedback{Ordinal: c.Ordinal}
		if c.Version == 0 {
			if c.Score != nil {
				item.InvalidProposal = staticRejection(c.Score.Reason)
			}
		} else {
			item.Change = arena.MutationSummary(c)
			if c.Score != nil {
				if d, ok := arena.TrainingComparison(*c.Score); ok {
					item.Measurement = measurement(d, ids)
				}
			}
		}
		items = append(items, item)
	}
	return items
}

func measurement(d arena.TrainingDelta, ids []string) *wire.TrainingMeasurement {
	m := &wire.TrainingMeasurement{
		K: d.K, Cases: d.Cases, BaselinePass: d.BaselinePass, CandidatePass: d.CandidatePass,
		BaselineTokens: d.BaselineTokens, CandidateTokens: d.CandidateTokens,
		BaselineP95MS: d.BaselineP95MS, CandidateP95MS: d.CandidateP95MS,
	}
	for _, counts := range d.Failures {
		switch {
		case counts[1] == 0:
			m.Fixed++
		case counts[1] > counts[0]:
			m.Regressed++
		default:
			m.StillFailing++
		}
	}
	// Keep regression examples first and preserve observation order on ties.
	// Cases outside the input window can contribute only to aggregate counts.
	for i, id := range ids {
		if counts, ok := d.Failures[id]; ok {
			row := wire.TrainingSample{
				Index: i + 1, Before: counts[0], After: counts[1], TurnFailures: d.TurnFailures[id],
				ToolCallFailures:        measuredPair(d.ToolCallFailures, id),
				ToolOrderFailures:       measuredPair(d.ToolOrderFailures, id),
				BusinessStateFailures:   measuredPair(d.BusinessStateFailures, id),
				BusinessEffectsFailures: measuredPair(d.BusinessEffectsFailures, id),
				EventDecisionFailures:   measuredPair(d.EventDecisionFailures, id),
				BriefingContentFailures: measuredPair(d.BriefingContentFailures, id),
				FinalAnswerFailures:     measuredPair(d.FinalAnswerFailures, id),
				JSONSchemaFailures:      measuredPair(d.JSONSchemaFailures, id),
			}
			if !row.ValidToolFailures() || !row.ValidBriefingFailures() {
				return nil
			}
			m.Samples = append(m.Samples, row)
		}
	}
	slices.SortStableFunc(m.Samples, func(a, b wire.TrainingSample) int {
		return (b.After - b.Before) - (a.After - a.Before)
	})
	m.Samples = m.Samples[:min(len(m.Samples), 8)]
	return m
}

func measuredPair(rows map[string][2]int, id string) *[2]int {
	if pair, ok := rows[id]; ok {
		return &pair
	}
	return nil
}
