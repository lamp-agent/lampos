package api

import (
	"bytes"
	"encoding/json"
)

// BusinessOutcomeEvent is a private attestation from an enrolled application.
// It carries neither the customer's feedback nor the application's ledger.
const BusinessOutcomeEvent = "agent.business.outcome"

type BusinessOutcome struct {
	Outcome string `json:"outcome"`
}

func (o BusinessOutcome) Valid() bool {
	switch o.Outcome {
	case "succeeded", "failed", "duplicate", "unintended", "human_handoff":
		return true
	}
	return false
}

// A final outcome is immutable. Reject repeated keys, aliases and additional
// data rather than letting a JSON decoder choose which assertion to keep.
func (o *BusinessOutcome) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if tag, err := d.Token(); err != nil || tag != json.Delim('{') {
		return ErrInvalid
	}
	if key, err := d.Token(); err != nil || key != "outcome" {
		return ErrInvalid
	}
	var next BusinessOutcome
	if err := d.Decode(&next.Outcome); err != nil || !next.Valid() || d.More() {
		return ErrInvalid
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') || !json.Valid(raw) {
		return ErrInvalid
	}
	*o = next
	return nil
}
