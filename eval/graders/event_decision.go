package graders

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

// A receipt has exactly one field. The ordinary struct decoder also accepts
// aliases and repeated keys, which could hide contradictory decisions.
func readEventDecision(raw json.RawMessage) (string, error) {
	if len(raw) > 8<<20 || !json.Valid(raw) {
		return "", api.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return "", api.ErrInvalid
	}
	key, err := d.Token()
	var decision string
	if err != nil || key != "decision" || d.Decode(&decision) != nil || d.More() || !wire.ValidEventDecision(decision) {
		return "", api.ErrInvalid
	}
	return decision, nil
}

// Delivery and content are independent. A wrong but coherent choice is a
// measured failure. Missing or contradictory evidence cannot train a candidate.
func (f traceFacts) eventOutcome(input json.RawMessage, oracle exactSpec, i Invariants, r eval.EpisodeResult) (*eval.ProactiveOutcome, error) {
	var in struct {
		Payload string `json:"event_payload"`
	}
	if err := decode(input, &in, false); err != nil {
		return nil, err
	}
	if _, err := wire.CanonicalEventPayload(in.Payload); err != nil {
		return nil, fmt.Errorf("%w: missing or invalid event payload", api.ErrInvalid)
	}
	wantPublish := i.EventDecision == "publish"
	if wantPublish && oracle.Answer == nil && oracle.Pattern == "" && !oracle.creatorSchema || !wantPublish && oracle.configured() {
		return nil, fmt.Errorf("%w: event decision conflicts with answer oracle", api.ErrInvalid)
	}
	if f.eventDecisionCount != 1 || (i.MaxSteps != nil && len(f.steps) == 0) ||
		r.Metrics.LLMSteps != nil && *r.Metrics.LLMSteps != int64(len(f.steps)) {
		return nil, fmt.Errorf("%w: incomplete event trajectory", api.ErrInvalid)
	}
	decision, err := readEventDecision(f.eventDecision)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid event decision receipt", err)
	}
	published := decision == "publish"
	var text *string
	if decode(r.Output, &text, false) != nil || text == nil || published && !nonemptyTurn(*text) || !published && *text != "" {
		return nil, fmt.Errorf("%w: event decision and public output disagree", api.ErrInvalid)
	}
	return &eval.ProactiveOutcome{ExpectedActionable: wantPublish, Published: published}, nil
}
