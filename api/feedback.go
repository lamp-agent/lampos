package api

import (
	"bytes"
	"encoding/json"
	"slices"
)

// FeedbackReason is a closed vocabulary. Omission is an unclassified vote,
// not a sixth reason and never a free-text comment.
type FeedbackReason string

const (
	FeedbackIncorrectAnswer FeedbackReason = "incorrect_answer"
	FeedbackWrongTool       FeedbackReason = "wrong_tool"
	FeedbackMissedContext   FeedbackReason = "missed_context"
	FeedbackIncompleteTask  FeedbackReason = "incomplete_task"
	FeedbackSlowResponse    FeedbackReason = "slow_response"
)

var feedbackReasonNames = []string{
	string(FeedbackIncorrectAnswer),
	string(FeedbackWrongTool),
	string(FeedbackMissedContext),
	string(FeedbackIncompleteTask),
	string(FeedbackSlowResponse),
}

// FeedbackReasonNames returns an independent copy for use as a query allowlist.
func FeedbackReasonNames() []string {
	return slices.Clone(feedbackReasonNames)
}

func (r FeedbackReason) Valid() bool {
	return slices.Contains(feedbackReasonNames, string(r))
}

type NegativeFeedback struct {
	Rating string         `json:"rating"`
	Reason FeedbackReason `json:"reason,omitempty"`
}

func (f NegativeFeedback) MarshalJSON() ([]byte, error) {
	if f.Rating != "negative" || f.Reason != "" && !f.Reason.Valid() {
		return nil, ErrInvalid
	}
	type wire NegativeFeedback
	return json.Marshal(wire(f))
}

// Decode the two exact keys once each. Ordinary struct decoding accepts
// aliases and duplicate keys and treats an explicit null as omission.
func (f *NegativeFeedback) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return ErrInvalid
	}
	var next NegativeFeedback
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return ErrInvalid
		}
		value, err := d.Token()
		text, ok := value.(string)
		if err != nil || !ok {
			return ErrInvalid
		}
		switch key {
		case "rating":
			if next.Rating != "" || text != "negative" {
				return ErrInvalid
			}
			next.Rating = text
		case "reason":
			if next.Reason != "" || !FeedbackReason(text).Valid() {
				return ErrInvalid
			}
			next.Reason = FeedbackReason(text)
		default:
			return ErrInvalid
		}
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') || next.Rating == "" || !json.Valid(raw) {
		return ErrInvalid
	}
	*f = next
	return nil
}
