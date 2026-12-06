package hands

import (
	"context"
	"errors"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func (id requestIdentity) allowEval(w http.ResponseWriter, session, run, scope string) bool {
	if !validEvalID(session) || !validEvalID(run) {
		respond(w, nil, api.ErrInvalid)
		return false
	}
	if id.authority != nil && (id.caller != identity.Runtime || id.agent.Act == nil || id.agent.Act.RunID != run || id.session != session) {
		respond(w, nil, api.ErrForbidden)
		return false
	}
	return id.allow(w, scope)
}

type evalLeaseKey struct{}

func (id requestIdentity) evalContext(ctx context.Context, check LeaseChecker) context.Context {
	if id.authority == nil {
		return ctx
	}
	return context.WithValue(ctx, evalLeaseKey{}, func(current context.Context) error {
		claims, err := id.authority.VerifyPassport(id.passport, id.owner, id.session, "")
		if err != nil || claims.Act == nil {
			return api.ErrForbidden
		}
		err = check(current, id.owner, *claims.Act)
		if err != nil && !errors.Is(err, ErrUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			return api.ErrForbidden
		}
		return err
	})
}

func (s *Service) registerEval(mux *http.ServeMux, auth func(func(http.ResponseWriter, *http.Request, requestIdentity)) http.HandlerFunc, check LeaseChecker) {
	mux.HandleFunc("POST /v1/hands/eval/swe", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.SWERequest
		if !decodeLimit(w, r, &q, 8<<20) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) || !id.allowEval(w, q.SessionID, q.RunID, q.Scope()) {
			return
		}
		out, err := s.sweOperation(id.evalContext(r.Context(), check), id.owner, q)
		respond(w, out, err)
	}))
	mux.HandleFunc("POST /v1/hands/eval/setup", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.EvalSetupRequest
		if decode(w, r, &q) && id.bindAgent(w, &q.AgentID, &q.AgentVersion) && id.allowEval(w, q.SessionID, q.RunID, wire.ScopeEvalSetup) {
			respond(w, struct{}{}, s.SetupEval(id.evalContext(r.Context(), check), id.owner, q))
		}
	}))
	mux.HandleFunc("POST /v1/hands/eval/action", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.EvalActionRequest
		if decode(w, r, &q) && id.bindAgent(w, &q.AgentID, &q.AgentVersion) && id.allowEval(w, q.SessionID, q.RunID, wire.EvalToolScope(q.Tool())) {
			respond(w, struct{}{}, s.EvalAction(id.evalContext(r.Context(), check), id.owner, q))
		}
	}))
	mux.HandleFunc("POST /v1/hands/eval/computer", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.DesktopRequest
		if !decode(w, r, &q) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) {
			return
		}
		scope := wire.EvalToolScope(q.EvalComputerTool())
		if scope == "" {
			respond(w, nil, api.ErrForbidden)
			return
		}
		if id.allowEval(w, q.SessionID, q.RunID, scope) {
			out, err := s.EvalComputer(id.evalContext(r.Context(), check), id.owner, q)
			respond(w, out, err)
		}
	}))
	mux.HandleFunc("POST /v1/hands/eval/read", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.ProbeRequest
		if !decode(w, r, &q) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) {
			return
		}
		scope := wire.EvalToolScope(q.CandidateTool())
		if scope == "" {
			respond(w, nil, api.ErrForbidden)
			return
		}
		if id.allowEval(w, q.SessionID, q.RunID, scope) {
			out, err := s.Probe(id.evalContext(r.Context(), check), id.owner, q)
			respond(w, out, err)
		}
	}))
	mux.HandleFunc("POST /v1/hands/eval/probe", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.ProbeRequest
		if decode(w, r, &q) && id.bindAgent(w, &q.AgentID, &q.AgentVersion) && id.allowEval(w, q.SessionID, q.RunID, wire.ScopeEvalProbe) {
			out, err := s.Probe(id.evalContext(r.Context(), check), id.owner, q)
			respond(w, out, err)
		}
	}))
	mux.HandleFunc("POST /v1/hands/eval/close", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.EvalCloseRequest
		if decode(w, r, &q) && id.bindAgent(w, &q.AgentID, &q.AgentVersion) && id.allowEval(w, q.SessionID, q.RunID, wire.ScopeEvalClose) {
			respond(w, struct{}{}, s.CloseEval(id.evalContext(r.Context(), check), id.owner, q.SessionID, q.RunID))
		}
	}))
}
