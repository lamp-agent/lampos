package hands

import (
	"context"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func (s *Service) speculativeWakeHandler(authority *identity.Authority, check LeaseChecker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, status := authenticateWorkload(r, "", authority)
		if status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
		var q wire.SpeculativeWakeRequest
		if !decodeLimit(w, r, &q, 2048) {
			return
		}
		grant, err := authority.VerifySpeculativeWake(id.passport, id.owner, q)
		if id.caller != identity.Runtime || q.SessionID != id.session || err != nil {
			respond(w, nil, api.ErrForbidden)
			return
		}
		leave, err := s.jobs.enter(wire.OwnerKey(id.owner))
		if err != nil {
			respond(w, nil, err)
			return
		}
		defer leave()
		actor := identity.Actor{SessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: q.AgentVersion}
		// The admission probe cannot outlive the signed permission. An
		// admitted hold has its own independent, bounded lifetime.
		probe, cancel := context.WithDeadline(identity.ManualControlContext(r.Context(), wire.SpeculativeWakeScope), grant.VerifiedDeadline())
		defer cancel()
		if err := check(probe, id.owner, actor); err != nil {
			respond(w, nil, err)
			return
		}
		if probe.Err() != nil {
			respond(w, nil, api.ErrForbidden)
			return
		}
		ctx := context.WithValue(r.Context(), requestSessionKey{}, id.session)
		accepted, err := s.WakeSpeculatively(ctx, id.owner, q.SessionID, time.Duration(q.HoldMS)*time.Millisecond)
		respond(w, wire.SpeculativeWakeResult{Accepted: accepted}, err)
	}
}
