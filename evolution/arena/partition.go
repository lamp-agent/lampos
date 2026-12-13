package arena

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

const (
	// ConversationPartition is pinned on the first committed generation.
	ConversationPartition = "conversation-v1"
	// LegacyPartition is used only to continue or verify existing proposals.
	LegacyPartition = "legacy-id-v0"
)

func partitionName(value string) string {
	if value == "" {
		return ConversationPartition
	}
	return value
}

func validPartition(value string) bool {
	return partitionName(value) == ConversationPartition || value == LegacyPartition
}

// A receipt without a marker predates conversation grouping. Never try both
// assignments until one succeeds. A pinned campaign dictates its partition.
func receiptPartition(pinned, measured string) (string, bool) {
	if measured == "" {
		measured = LegacyPartition
	}
	return measured, validPartition(measured) && (pinned == "" || pinned == measured)
}

type rankedCase struct {
	item  eval.Case
	group [sha256.Size]byte
}

// Use all user turns as one group. Case IDs may depend on the answer or be
// chosen by the creator. They can order rows inside a group but never decide
// whether a conversation is available for training.
func rankConversations(cases []eval.Case) ([]rankedCase, int, error) {
	ranked := make([]rankedCase, len(cases))
	groups := make(map[[sha256.Size]byte]bool)
	for i, c := range cases {
		var input evo.AgentSuiteCase
		if json.Unmarshal(c.Input, &input) != nil || strings.TrimSpace(input.Prompt) == "" {
			return nil, 0, api.ErrInvalid
		}
		key := sha256.Sum256([]byte(input.ConversationKey()))
		ranked[i] = rankedCase{item: c, group: key}
		groups[key] = true
	}
	slices.SortFunc(ranked, func(a, b rankedCase) int {
		if cmp := bytes.Compare(a.group[:], b.group[:]); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.item.ID, b.item.ID)
	})
	return ranked, len(groups), nil
}

// SplitHoldout returns the current partition for a fresh personal campaign.
// Two empty groups mean the rows cannot supply an independent holdout.
func SplitHoldout(cases []eval.Case) (train, holdout []eval.Case) {
	train, holdout, _ = SplitPersonal(cases, ConversationPartition)
	return train, holdout
}

func SplitPersonal(cases []eval.Case, partition string) (train, holdout []eval.Case, err error) {
	if !validPartition(partition) {
		return nil, nil, api.ErrInvalid
	}
	if len(cases) < 4 {
		return slices.Clone(cases), nil, nil
	}
	ranked, groups, err := rankConversations(cases)
	if err != nil {
		return nil, nil, err
	}
	if groups < 2 {
		return nil, nil, api.ErrConflict
	}
	if partition == LegacyPartition {
		train, holdout = legacyHoldout(cases)
		hidden := make(map[string]bool, len(holdout))
		for _, c := range holdout {
			hidden[c.ID] = true
		}
		for i := 1; i < len(ranked); i++ {
			if ranked[i-1].group == ranked[i].group && hidden[ranked[i-1].item.ID] != hidden[ranked[i].item.ID] {
				// Their training inputs were already visible. Reassigning them
				// during a takeover would not make this an independent test.
				return nil, nil, api.ErrConflict
			}
		}
		return train, holdout, nil
	}
	hidden := max(1, (groups+2)/4)
	group := 0
	for i, r := range ranked {
		if i > 0 && ranked[i-1].group != r.group {
			group++
		}
		if group < hidden {
			holdout = append(holdout, r.item)
		} else {
			train = append(train, r.item)
		}
	}
	return train, holdout, nil
}

func subjectDigest(q evo.ArenaRequest) string {
	if q.CampaignID == "" || !api.ValidAgentID(q.AgentID) || q.BaselineVersion < 1 || q.CandidateVersion <= q.BaselineVersion {
		return ""
	}
	// Versions are immutable within an Agent. The campaign ID additionally
	// prevents cross-campaign reuse without exposing an owner identifier.
	raw, _ := json.Marshal([]any{q.CampaignID, q.AgentID, q.BaselineVersion, q.CandidateVersion})
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// VerifyPersonalHoldout binds the positive score to the persisted personal
// rows, including their oracles, at scoring, completion and delayed approval.
func VerifyPersonalHoldout(rows []json.RawMessage, partition string, card evo.Scorecard, subject evo.ArenaRequest) bool {
	var ev evidence
	if card.Verdict != evo.Passed || len(rows) == 0 || json.Unmarshal(card.Evidence, &ev) != nil || ev.AgentSuite != nil || len(ev.Failures) != 0 {
		return false
	}
	version, ok := receiptPartition(partition, ev.TrainingPartition)
	if !ok || (version == LegacyPartition && len(rows) < 4) {
		return false
	}
	// Only historical unmarked receipts predate subject binding.
	if (ev.TrainingPartition != "" || ev.Subject != "") && (ev.Subject == "" || ev.Subject != subjectDigest(subject)) {
		return false
	}
	cases, err := targetedCases(rows)
	if err != nil {
		return false
	}
	train, holdout, err := SplitPersonal(cases, version)
	return err == nil && matchesMatrix(ev.Targeted, train) && (len(holdout) > 0) == (ev.Holdout != nil) &&
		(ev.Holdout == nil || matchesMatrix(*ev.Holdout, holdout) && holdoutPassed(*ev.Holdout)) &&
		ev.Targeted.Baseline.PassAll == card.TargetedBaseline && ev.Targeted.Candidate.PassAll == card.TargetedCandidate
}
