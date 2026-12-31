package store

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/memstore"
	"github.com/lamp-agent/lampos/harness/store/pgstore"
)

// EnsureExternalDot prepares a new business room. Only the native SQL store
// can recognize an initialized owner. Preserve custom bootstrap hooks.
func EnsureExternalDot(ctx context.Context, repo harness.SessionStore, o api.Scope) (harness.Dot, error) {
	backend := repo
	if cached, ok := repo.(*Cached); ok {
		backend = cached.Repository
	}
	if db, ok := backend.(*Postgres); ok {
		return db.EnsureExternalDot(ctx, o)
	}
	dot, _, err := repo.EnsureDot(ctx, o)
	return dot, err
}

// AdvancedCanvasHead returns the new writable head only when immutable canvas
// receipts account for every intervening event. A model result can then be
// committed without repeating inference or overwriting a conversational turn.
func AdvancedCanvasHead(ctx context.Context, repo harness.SessionStore, before harness.Session) (harness.Session, error) {
	if advance := sessionChecks(repo).CanvasHead; advance != nil {
		return advance(ctx, before)
	}
	return harness.Session{}, api.ErrConflict
}

// ParticipantFeedbackWriter returns only writers that verify the actor under
// the run lock, even when GetRun omits a quarantined input. An adapter that
// embeds a store but overrides its feedback method must not inherit this trust.
func ParticipantFeedbackWriter(runs RunStore) (ReasonedNegativeFeedbackStore, bool) {
	switch db := runs.(type) {
	case *Memory:
		return db, true
	case *Postgres:
		return db, true
	default:
		return nil, false
	}
}

// The room's shared owner does not identify an individual business actor.
// A room participant has canonical ingress evidence; delegated task sessions
// retain the initiating participant in the durable child run.
func AuthorizeSessionParticipant(ctx context.Context, db any, room harness.Session) error {
	return contracts.CheckSessionParticipant(ctx, room, sessionChecks(db).Participant)
}

func sessionChecks(db any) contracts.SessionChecks {
	if cache, ok := db.(*Cached); ok {
		db = cache.Repository
	}
	memory, memOK := memstore.SessionChecks(db)
	postgres, pgOK := pgstore.SessionChecks(db)
	switch {
	case memOK && !pgOK:
		return memory
	case pgOK && !memOK:
		return postgres
	default:
		return contracts.SessionChecks{}
	}
}
