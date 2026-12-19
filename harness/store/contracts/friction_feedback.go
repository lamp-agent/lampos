package contracts

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

const NegativeFeedbackEvent = "agent.feedback.negative"

// NegativeFeedbackStore records at most one negative vote on the user's own
// run. The durable journal doubles as the asynchronous scheduler's source.
type NegativeFeedbackStore interface {
	RecordNegativeFeedback(context.Context, api.Scope, string) error
}

// ReasonedNegativeFeedbackStore adds an optional, immutable classification.
// Legacy callers may retry a vote without knowing its original reason.
type ReasonedNegativeFeedbackStore interface {
	NegativeFeedbackStore
	RecordNegativeFeedbackWithReason(context.Context, api.Scope, string, api.FeedbackReason) error
}

type feedbackReceipt struct {
	Reason api.FeedbackReason `json:"reason,omitempty"`
}

func FeedbackData(reason api.FeedbackReason) (json.RawMessage, error) {
	if reason != "" && !reason.Valid() {
		return nil, api.ErrInvalid
	}
	return json.Marshal(feedbackReceipt{Reason: reason})
}

func CheckFeedbackRetry(data json.RawMessage, reason api.FeedbackReason) error {
	if reason == "" {
		return nil
	}
	var first feedbackReceipt
	if err := json.Unmarshal(data, &first); err != nil {
		return err
	}
	if first.Reason != reason {
		return api.ErrConflict
	}
	return nil
}

// A scheduled business run carries the trigger creator's participant for
// authorization, not as the author of a new user turn. Apply this check
// only to new receipts so authenticated retries of old votes stay idempotent.
func (r *Run) AcceptsNewFeedback(owner api.Scope) bool {
	return !strings.HasPrefix(owner.TenantID, "app.") || (r.Origin == OriginUserTurn && r.Kind == KindTurn)
}

func FeedbackActor(ctx context.Context, owner api.Scope) (api.Participant, error) {
	actor, ok := api.InitiatingParticipant(ctx)
	if !ok && !strings.HasPrefix(owner.TenantID, "app.") {
		return api.Participant{}, nil
	}
	if !ok || !api.ValidExternalID(actor.ActorID) || (actor.ActorType != "HUMAN" && actor.ActorType != "AGENT" && actor.ActorType != "SYSTEM") {
		return api.Participant{}, api.ErrForbidden
	}
	return actor, nil
}
