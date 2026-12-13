package arena

import (
	"strings"

	"github.com/lamp-agent/lampos/eval"
)

// Only the locked suite supplies the expected decision. Keep the labels in
// memory while scoring or rechecking one partition, never in the receipt.
func (p trialPlan) contentLabels(cases suite) map[string]bool {
	if !p.checkContent {
		return nil
	}
	labels := make(map[string]bool)
	for _, item := range cases {
		if c := p.creator[item.ID]; c.EventPayload != "" {
			labels[item.ID] = !c.ExpectSuppressed
		}
	}
	return labels
}

// P means no content violation. Count a wrong body only when the expected
// and observed decisions are both publish. In particular the empty output
// of a missed alert may fail its oracle, but is not an incorrect briefing.
func (c trialChecks) recordBriefing(id string, trial int, status eval.TrialStatus, wantPublish, passed bool, observed *eval.ProactiveOutcome, criteria map[string]float64) bool {
	decision, measured := criteria["event_decision"]
	if !measured || decision != 0 && decision != 1 || observed == nil || observed.ExpectedActionable != wantPublish ||
		(decision == 1) != (observed.Published == wantPublish) || passed != (status == eval.TrialPassed) {
		return false
	}
	outcome, graded := criteria["outcome"]
	if graded != wantPublish || graded && outcome != 0 && outcome != 1 {
		return false
	}
	if !wantPublish || !observed.Published {
		outcome = 1
	}
	return c.BriefingContent.record(id, trial, status, map[string]float64{"outcome": outcome}, "outcome")
}

// A decision and a content miss are disjoint within a trial. Every event
// has the same receipt shape, including those with no required text.
func (c trialChecks) completeContent(enabled bool, failed map[string]uint8) bool {
	if !enabled {
		return c.BriefingContent == nil
	}
	if !c.BriefingContent.complete(c.Events, failed) {
		return false
	}
	for id, body := range c.BriefingContent {
		decision, schema := c.Events[id], c.Schemas[id]
		if len(decision) != trials || schema != "" && len(schema) != trials {
			return false
		}
		for i := range trials {
			if decision[i] == 'F' && body[i] != 'P' || decision[i] == 'P' && schema != "" && body[i] != schema[i] {
				return false
			}
		}
	}
	return true
}

func (c trialChecks) validContent(labels map[string]bool, failed map[string]uint8) bool {
	if !c.completeContent(labels != nil, failed) || len(c.BriefingContent) != len(labels) {
		return false
	}
	for id, wantPublish := range labels {
		if result, ok := c.BriefingContent[id]; !ok || !wantPublish && !allTrialsPassed(result) {
			return false
		}
	}
	return true
}

// A corrected decision or shorter trajectory cannot pay for more wrong
// messages on a different case. Compare each case within its own partition.
func (pair comparison) contentRegressed() bool {
	b, c := pair.Baseline.BriefingContent, pair.Candidate.BriefingContent
	if len(b) != len(c) {
		return true
	}
	for id, before := range b {
		if after, ok := c[id]; !ok || strings.Count(after, "F") > strings.Count(before, "F") {
			return true
		}
	}
	return false
}
