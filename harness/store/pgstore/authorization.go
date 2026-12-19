package pgstore

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// SessionChecks recognizes Postgres and wrappers embedding it. Private methods
// prevent an adapter from substituting its own authorization decisions.
func SessionChecks(repo any) (contracts.SessionChecks, bool) {
	r, ok := repo.(interface {
		sessionParticipant(context.Context, harness.Session, api.Participant) (bool, error)
		advancedCanvasHead(context.Context, harness.Session) (harness.Session, error)
	})
	if !ok {
		return contracts.SessionChecks{}, false
	}
	return contracts.SessionChecks{Participant: r.sessionParticipant, CanvasHead: r.advancedCanvasHead}, true
}
