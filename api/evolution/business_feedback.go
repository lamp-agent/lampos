package evolution

import (
	"bytes"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// Only a verified briefing review can contribute a decision or content
// error. These categories are never user-supplied /feedback reasons.
func businessFeedbackReason(name string) bool {
	return name == "false_positive" || name == "false_negative" || name == "incorrect_briefing" || api.FeedbackReason(name).Valid()
}

// ValidBusinessFeedbackReasons allows legacy unclassified votes. A classified
// vote belongs to exactly one bucket, so these counts cannot exceed the total.
func ValidBusinessFeedbackReasons(count int, reasons map[string]int) bool {
	if count < 0 || count > 64 {
		return false
	}
	remaining := count
	for name, n := range reasons {
		if !businessFeedbackReason(name) || n < 1 || n > remaining {
			return false
		}
		remaining -= n
	}
	return true
}

type campaignWire Campaign

// FeedbackGate is derived from the scheduler's frozen business feedback.
// Its bits select independent training measurements. Never send the mask,
// a case ID, a customer record or a held-out result to synthesis.
type FeedbackGate uint8

const (
	RequireMissedAlert FeedbackGate = 1 << iota
	RequireUnwantedAlert
	RequireWrongTool
	RequireIncorrectAnswer
	RequireMissedContext
	RequireIncompleteTask
	// RequireBriefingRepair strengthens each selected decision direction.
	// This modifier is never itself a feedback category or a diagnosis.
	RequireBriefingRepair
	// RequireIncorrectBriefing checks an expected, actually published
	// message with incorrect content. Always pair it with RequireBriefingRepair.
	RequireIncorrectBriefing
)

// ReviewedDecisions reproduces the v1 contract, including for a mixed batch
// admitted before conversation feedback began requiring separate evidence.
func ReviewedDecisions(reasons map[string]int) (g FeedbackGate) {
	if reasons["false_negative"] > 0 {
		g |= RequireMissedAlert
	}
	if reasons["false_positive"] > 0 {
		g |= RequireUnwantedAlert
	}
	return g
}

// FeedbackRequirements selects the v2 checks for each classified vote.
// A slow response needs a production latency objective. Timing a synthetic
// offline prompt cannot establish that a customer's wait was reproduced.
func FeedbackRequirements(reasons map[string]int) FeedbackGate {
	g := ReviewedDecisions(reasons)
	if reasons[string(api.FeedbackWrongTool)] > 0 {
		g |= RequireWrongTool
	}
	if reasons[string(api.FeedbackIncorrectAnswer)] > 0 {
		g |= RequireIncorrectAnswer
	}
	if reasons[string(api.FeedbackMissedContext)] > 0 {
		g |= RequireMissedContext
	}
	if reasons[string(api.FeedbackIncompleteTask)] > 0 {
		g |= RequireIncompleteTask
	}
	return g
}

// FeedbackRepairs is the v3 contract for batches with a reviewed briefing.
// Zero means this version does not apply to the frozen feedback.
func FeedbackRepairs(reasons map[string]int) FeedbackGate {
	if ReviewedDecisions(reasons) == 0 {
		return 0
	}
	return FeedbackRequirements(reasons) | RequireBriefingRepair
}

// FeedbackContent selects v4 only when the batch contains a reviewed
// content failure. Preserve independent chat and notification obligations.
func FeedbackContent(reasons map[string]int) FeedbackGate {
	if reasons["incorrect_briefing"] <= 0 {
		return 0
	}
	return FeedbackRequirements(reasons) | RequireBriefingRepair | RequireIncorrectBriefing
}

// MatchesFeedback accepts the original controls of historical campaigns.
// No unmarked or earlier campaign could have admitted a content vote.
func (g FeedbackGate) MatchesFeedback(reasons map[string]int) bool {
	if content := FeedbackContent(reasons); content != 0 {
		return g == content
	}
	return g == 0 || g == ReviewedDecisions(reasons) || g == FeedbackRequirements(reasons) || g == FeedbackRepairs(reasons)
}

// Enforce the same boundary for direct and remote control implementations.
// A bad aggregate must not turn into a free-text field on a public campaign.
func (c Campaign) MarshalJSON() ([]byte, error) {
	if !ValidBusinessFeedbackReasons(c.BusinessFeedbackCount, c.BusinessFeedbackReasons) {
		return nil, api.ErrInvalid
	}
	return json.Marshal(campaignWire(c))
}

func (c *Campaign) UnmarshalJSON(raw []byte) error {
	var wire struct {
		campaignWire
		Count   feedbackCount   `json:"business_feedback_count"`
		Reasons feedbackReasons `json:"business_feedback_reasons"`
	}
	wire.Count = -1 // Older campaigns may omit the total entirely.
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &wire) != nil {
		return api.ErrInvalid
	}
	row := Campaign(wire.campaignWire)
	row.BusinessFeedbackCount = max(0, int(wire.Count))
	row.BusinessFeedbackReasons = wire.Reasons
	if !ValidBusinessFeedbackReasons(row.BusinessFeedbackCount, row.BusinessFeedbackReasons) {
		return api.ErrInvalid
	}
	*c = row
	return nil
}

type feedbackCount int
type feedbackReasons map[string]int

func (n *feedbackCount) UnmarshalJSON(raw []byte) error {
	// A second value, a negative total or explicit null cannot stand for an
	// absent count. Unmarshaling null into an integer leaves it unchanged.
	if *n != -1 || json.Unmarshal(raw, (*int)(n)) != nil || *n < 0 {
		return api.ErrInvalid
	}
	return nil
}

func (m *feedbackReasons) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if start, err := d.Token(); err != nil || start != json.Delim('{') || *m != nil {
		return api.ErrInvalid
	}
	reasons := make(feedbackReasons)
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || !businessFeedbackReason(name) || reasons[name] != 0 {
			return api.ErrInvalid
		}
		var count int
		if d.Decode(&count) != nil || count < 1 {
			return api.ErrInvalid
		}
		reasons[name] = count
	}
	*m = reasons
	return nil
}
