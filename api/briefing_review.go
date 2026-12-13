package api

import (
	"bytes"
	"encoding/json"
)

// BriefingReview is the subscribed human's expectation for one whole batch.
// A content verdict applies only to a wanted, published briefing. Runtime
// verifies the actual decision and derives the feedback category.
type BriefingReview struct {
	Expected       string `json:"expected_decision"`
	ContentVerdict string `json:"content_verdict,omitempty"`
}

func (r BriefingReview) Valid() bool {
	if r.ContentVerdict == "" {
		return r.Expected == "publish" || r.Expected == "suppress"
	}
	return r.Expected == "publish" && (r.ContentVerdict == "correct" || r.ContentVerdict == "incorrect")
}

// Only omission means "no content assessment". Reject nulls, empty values,
// duplicate keys and case aliases before recording either immutable choice.
func (r *BriefingReview) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return ErrInvalid
	}
	var v BriefingReview
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return ErrInvalid
		}
		var choice string
		if err := d.Decode(&choice); err != nil || choice == "" {
			return ErrInvalid
		}
		switch {
		case key == "expected_decision" && v.Expected == "":
			v.Expected = choice
		case key == "content_verdict" && v.ContentVerdict == "":
			v.ContentVerdict = choice
		default:
			return ErrInvalid
		}
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') || !json.Valid(raw) || !v.Valid() {
		return ErrInvalid
	}
	*r = v
	return nil
}
