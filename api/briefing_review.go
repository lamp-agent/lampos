package api

import (
	"bytes"
	"encoding/json"
)

// BriefingReview is the business user's expectation for one whole batch.
// Runtime derives the observed decision, model revision and feedback category.
type BriefingReview struct {
	Expected string `json:"expected_decision"`
}

func (r BriefingReview) Valid() bool { return r.Expected == "publish" || r.Expected == "suppress" }

// Accept exactly one field. In particular, an ambiguous repeated decision
// must never become an immutable vote.
func (r *BriefingReview) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return ErrInvalid
	}
	if k, err := d.Token(); err != nil || k != "expected_decision" {
		return ErrInvalid
	}
	var v BriefingReview
	if err := d.Decode(&v.Expected); err != nil || !v.Valid() {
		return ErrInvalid
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') || !json.Valid(raw) {
		return ErrInvalid
	}
	*r = v
	return nil
}
