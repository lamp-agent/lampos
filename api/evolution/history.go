package evolution

import (
	"context"
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"

	"github.com/lamp-agent/lampos/api"
)

// HistoryReader is a creator-only read model. It neither authorizes a
// decision nor participates in training, selection or evaluation.
type HistoryReader interface {
	ListHistory(context.Context, api.Scope, string, HistoryQuery) ([]Campaign, error)
}

const HistoryPageSize = 100

type HistoryQuery struct {
	Days   int    `json:"history_days"`
	Before string `json:"before,omitempty"`
}

var historyID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func (q HistoryQuery) Valid() bool {
	return q.Days >= 1 && q.Days <= 30 && (q.Before == "" || historyID.MatchString(q.Before))
}

func ParseHistoryQuery(raw string) (HistoryQuery, error) {
	v, err := url.ParseQuery(raw)
	days, errDays := strconv.Atoi(v.Get("history_days"))
	q := HistoryQuery{Days: days, Before: v.Get("before")}
	if err != nil || errDays != nil || !q.Valid() || strconv.Itoa(days) != v.Get("history_days") {
		return HistoryQuery{}, api.ErrInvalid
	}
	for key, values := range v {
		if (key != "history_days" && key != "before") || len(values) != 1 || values[0] == "" {
			return HistoryQuery{}, api.ErrInvalid
		}
	}
	return q, nil
}

type CampaignHistory struct {
	Candidates       []CandidateHistory    `json:"candidates"`
	ManualRollback   *bool                 `json:"manual_rollback,omitempty"`
	BusinessReceipts *BusinessOutcomeTrial `json:"business_receipts,omitempty"`
}

type CandidateHistory struct {
	Ordinal  int          `json:"ordinal"`
	Version  int          `json:"candidate_version,omitempty"`
	Verdict  string       `json:"gate_verdict,omitempty"`
	Training *HistoryPair `json:"training,omitempty"`
	Holdout  *HistoryPair `json:"holdout,omitempty"`
	Anchor   *HistoryPair `json:"anchor,omitempty"`
}

// A holdout with fewer than two verified independent conversations exposes
// only its denominator. Older receipts may not record this group count.
type HistoryPair struct {
	Cases     int         `json:"cases"`
	K         int         `json:"trials_per_case"`
	Baseline  *HistoryArm `json:"baseline,omitempty"`
	Candidate *HistoryArm `json:"candidate,omitempty"`
}

type HistoryArm struct {
	Passed int     `json:"passed"`
	Tokens int64   `json:"tokens"`
	P95MS  float64 `json:"p95_ms"`
}

func (a *HistoryArm) UnmarshalJSON(raw []byte) error {
	var v struct {
		Passed *int     `json:"passed"`
		Tokens *int64   `json:"tokens"`
		P95MS  *float64 `json:"p95_ms"`
	}
	if json.Unmarshal(raw, &v) != nil || v.Passed == nil || v.Tokens == nil || v.P95MS == nil {
		return api.ErrInvalid
	}
	*a = HistoryArm{Passed: *v.Passed, Tokens: *v.Tokens, P95MS: *v.P95MS}
	return nil
}

// A partially exported ledger cannot stand in for an arm with zero
// receipts. Check presence separately from numeric range validation.
func (h *CampaignHistory) UnmarshalJSON(raw []byte) error {
	type plain CampaignHistory
	var v plain
	if json.Unmarshal(raw, &v) != nil {
		return api.ErrInvalid
	}
	if v.BusinessReceipts != nil {
		var totals struct {
			Arms map[string]map[string]*int64 `json:"business_receipts"`
		}
		if json.Unmarshal(raw, &totals) != nil || len(totals.Arms) != 2 {
			return api.ErrInvalid
		}
		for _, side := range []string{"baseline", "candidate"} {
			for _, key := range []string{"succeeded", "failed", "human_handoff", "unintended", "duplicate", "pending"} {
				if totals.Arms[side][key] == nil {
					return api.ErrInvalid
				}
			}
		}
	}
	*h = CampaignHistory(v)
	return nil
}

func HistoryFrozen(status string) bool {
	return status == Promoted || status == RolledBack || status == Rejected || status == Failed
}

// ValidHistory also protects offline exports and split-service responses.
// Never render a partial pair, live measurements or a singleton holdout.
func (c Campaign) ValidHistory() bool {
	h := c.History
	if h == nil || h.Candidates == nil || len(h.Candidates) > 9 || !historyID.MatchString(c.ID) ||
		!api.ValidAgentID(c.AgentID) || api.IsSystemAgentID(c.AgentID) || c.CreatedAt.IsZero() || c.BaselineVersion < 1 ||
		(h.ManualRollback != nil && c.Status != RolledBack) {
		return false
	}
	frozen := HistoryFrozen(c.Status)
	if !frozen && c.Status != Queued && c.Status != Running && c.Status != PendingApproval && c.Status != CanaryActive {
		return false
	}
	if r := h.BusinessReceipts; r != nil {
		if c.Status != RolledBack && c.Status != Promoted || c.Winner <= c.BaselineVersion {
			return false
		}
		for _, a := range []BusinessOutcomeCohort{r.Baseline, r.Candidate} {
			if min(a.Succeeded, a.Failed, a.Duplicate, a.Unintended, a.HumanHandoff, a.Pending) < 0 {
				return false
			}
		}
	}
	last := c.BaselineVersion
	for i, p := range h.Candidates {
		if p.Ordinal != i+1 || (p.Version != 0 && p.Version <= last) || (p.Verdict != "" && p.Verdict != Passed && p.Verdict != Rejected) {
			return false
		}
		if p.Version != 0 {
			last = p.Version
		}
		if p.Training == nil && p.Anchor == nil && p.Holdout == nil {
			continue
		}
		if !frozen || p.Version == 0 || p.Verdict == "" || !p.Training.valid(false) || !p.Anchor.valid(false) || !p.Holdout.valid(true) {
			return false
		}
	}
	return true
}

func (p *HistoryPair) valid(hidden bool) bool {
	if p == nil {
		return true
	}
	if p.Cases <= 0 || p.K <= 0 {
		return false
	}
	if hidden {
		if p.Baseline == nil && p.Candidate == nil {
			return true
		}
		if p.Cases == 1 {
			return false
		}
	}
	for _, a := range []*HistoryArm{p.Baseline, p.Candidate} {
		if a == nil || a.Passed < 0 || a.Passed > p.Cases || a.Tokens < 0 || a.P95MS <= 0 {
			return false
		}
	}
	return true
}
