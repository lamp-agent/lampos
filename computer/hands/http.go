package hands

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (s *Service) Handler(token string) (http.Handler, error) {
	if strings.TrimSpace(token) == "" {
		return nil, api.ErrInvalid
	}
	return s.handler(token, nil, nil), nil
}

func (s *Service) SignedHandler(authority *identity.Authority, check LeaseChecker) (http.Handler, error) {
	if authority == nil || check == nil {
		return nil, api.ErrInvalid
	}
	return s.handler("", authority, check), nil
}

func (s *Service) handler(token string, authority *identity.Authority, check LeaseChecker) http.Handler {
	mux := http.NewServeMux()
	if authority != nil {
		mux.HandleFunc("POST /v1/hands/computer/erase", s.eraseHandler(authority))
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	})
	wrap := func(releaseOnly bool, fn func(http.ResponseWriter, *http.Request, requestIdentity)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			id, status := authenticate(r, token, authority)
			if status != 0 {
				http.Error(w, http.StatusText(status), status)
				return
			}
			if !releaseOnly {
				leave, err := s.jobs.enter(wire.OwnerKey(id.owner))
				if err != nil {
					respond(w, nil, err)
					return
				}
				defer leave()
			}
			id.check = check
			if authority != nil && id.caller == identity.Runtime {
				act := id.agent.Act
				if act == nil {
					respond(w, nil, api.ErrForbidden)
					return
				}
				checkCtx := r.Context()
				if releaseOnly {
					checkCtx = identity.LeaseReleaseContext(checkCtx)
				}
				if err := check(checkCtx, id.owner, *act); err != nil {
					if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrCapacity) || errors.Is(err, context.DeadlineExceeded) {
						respond(w, nil, err)
					} else {
						respond(w, nil, api.ErrForbidden)
					}
					return
				}
			}
			ctx := context.WithValue(r.Context(), requestSessionKey{}, id.session)
			fn(w, r.WithContext(ctx), id)
		}
	}
	auth := func(fn func(http.ResponseWriter, *http.Request, requestIdentity)) http.HandlerFunc {
		return wrap(false, fn)
	}
	mux.HandleFunc("POST /v1/hands/plugins", auth(s.driverPlugins))
	mux.HandleFunc("POST /v1/hands/workspace/snapshot", auth(s.workspaceSnapshot))
	mux.HandleFunc("POST /v1/hands/preview/ports", auth(s.listPreviewPorts))
	mux.HandleFunc("GET /v1/hands/preview/{sandbox}/{port}", auth(s.previewTunnel))
	if authority != nil {
		mux.HandleFunc("POST "+wire.SpeculativeWakePath, s.speculativeWakeHandler(authority, check))
	}
	for _, action := range []string{wire.LeaseAcquire, wire.LeaseRenew, wire.LeaseRelease} {
		mux.HandleFunc("POST /v1/hands/sandbox-lease/"+action, wrap(action == wire.LeaseRelease, s.sandboxLeaseHandler(action)))
	}
	mux.HandleFunc("POST /v1/hands/run", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.RunRequest
		if !decode(w, r, &q) || !id.checkSession(w, q.SessionID) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) || !id.allowScript(w, q.Lane, q.Skill, q.BundleDigest) {
			return
		}
		if q.BrowserWorkflow && !id.bindBrowser(w, &q.RunID, &q.OperationID, "") {
			return
		}
		v, err := s.Run(r.Context(), id.owner, q)
		respond(w, v, err)
	}))
	mux.HandleFunc("POST /v1/hands/workspace/purge", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.PurgeWorkspaceRequest
		if !decode(w, r, &q) || !id.checkSession(w, q.SessionID) || !id.allowMaintenance(r.Context(), w, wire.PurgeWorkspaceScope) {
			return
		}
		respond(w, struct{}{}, s.PurgeWorkspace(r.Context(), id.owner, q.SessionID))
	}))
	mux.HandleFunc("POST /v1/hands/computer/reset", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.ResetComputerRequest
		if !decode(w, r, &q) || !id.allowMaintenance(r.Context(), w, wire.ResetComputerScope) {
			return
		}
		respond(w, struct{}{}, s.ResetComputer(r.Context(), id.owner, q.OperationID))
	}))
	mux.HandleFunc("POST /v1/hands/desktop", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.DesktopRequest
		if !decode(w, r, &q) {
			return
		}
		_, manual := wire.DesktopPermission(q.Action)
		if manual && q.SessionID == "" {
			q.SessionID = id.session
		}
		if !id.checkSession(w, q.SessionID) || !id.bindAgent(w, &q.AgentID, &q.AgentVersion) || !id.allowDesktop(r.Context(), w, q.Action, wire.InspectionCommand(q)) {
			return
		}
		if wire.IsSemanticAction(q.Action) && !id.bindBrowser(w, &q.RunID, &q.OperationID, "") {
			return
		}
		v, err := s.Desktop(r.Context(), id.owner, q)
		if q.Action == "status" && err == nil {
			// Status measures the live count, including a definitive zero.
			respond(w, struct {
				wire.DesktopResult
				ActiveLeaseCount int `json:"active_lease_count"`
			}{v, v.ActiveLeaseCount}, nil)
			return
		}
		respond(w, v, err)
	}))
	mux.HandleFunc("GET /v1/hands/desktop/stream/{lease}", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		if !wire.ValidSessionID(id.session) {
			respond(w, nil, api.ErrForbidden)
			return
		}
		if id.allowDesktop(r.Context(), w, "stream", false) {
			s.streamHTTP(w, r, id)
		}
	}))
	attachOrStart := auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.StartJobRequest
		if !decode(w, r, &q) || !id.checkSession(w, q.SessionID) {
			return
		}
		if q.Desktop != nil {
			if !wire.IsJobDesktopAction(q.Desktop.Action) {
				respond(w, nil, api.ErrInvalid)
				return
			}
			if !id.bindAgent(w, &q.Desktop.AgentID, &q.Desktop.AgentVersion) || !id.allowDesktop(r.Context(), w, q.Desktop.Action, wire.InspectionCommand(*q.Desktop)) {
				return
			}
			if wire.IsBrowserJob(q.Desktop.Action) && !id.bindBrowser(w, &q.Desktop.RunID, &q.Desktop.OperationID, q.OperationID) {
				return
			}
		} else if !id.bindAgent(w, &q.Run.AgentID, &q.Run.AgentVersion) || !id.allowScript(w, q.Run.Lane, q.Run.Skill, q.Run.BundleDigest) {
			return
		} else if q.Run.BrowserWorkflow && !id.bindBrowser(w, &q.Run.RunID, &q.Run.OperationID, q.OperationID) {
			return
		}
		v, err := s.AttachOrStartJob(id.jobContext(r.Context()), id.owner, q)
		respond(w, v, err)
	})
	mux.HandleFunc("POST /v1/hands/jobs/attach-or-start", attachOrStart)
	mux.HandleFunc("POST /v1/hands/jobs/get", auth(func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.GetJobRequest
		if !decode(w, r, &q) || !id.checkSession(w, q.SessionID) {
			return
		}
		if id.authority != nil && id.caller != identity.Runtime {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		v, err := s.GetJob(id.jobContext(r.Context()), id.owner, q)
		if err != nil {
			respond(w, nil, err)
			return
		}
		if id.caller == identity.Runtime {
			agent, version, err := api.NormalizeAgentRef(v.AgentID, v.AgentVersion)
			if err != nil || agent != id.agent.AgentID || version != id.agent.AgentVersion {
				respond(w, nil, api.ErrForbidden)
				return
			}
		}
		if v.Action == "script" {
			if !id.allowScript(w, v.Lane, v.Skill, v.BundleDigest) || v.BrowserWorkflow && !id.allow(w, "computer:personal:browser") {
				return
			}
		} else if !id.allowDesktop(r.Context(), w, v.Action, v.Inspection) {
			return
		}
		respond(w, v, nil)
	}))
	if s.cfg.EnableEval {
		s.registerEval(mux, auth, check)
	}
	return telemetry.Middleware("computerd.rpc", mux)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	return decodeLimit(w, r, dst, 2<<20)
}
func decodeLimit(w http.ResponseWriter, r *http.Request, dst any, limit int64) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(json.RawMessage)) != io.EOF {
		http.Error(w, "invalid request", 400)
		return false
	}
	return true
}

func respond(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Cache-Control", "no-store")
	if err != nil {
		f := fault.Classify(fault.Transport(err))
		switch {
		case errors.Is(err, ErrWrongHost):
			f = fault.HTTP(http.StatusConflict, "wrong_host", err)
		case f.Category() == fault.TransientUpstream && errors.Is(err, context.DeadlineExceeded):
			f = fault.HTTP(http.StatusGatewayTimeout, "upstream_timeout", err)
		}
		fault.WriteHTTP(w, f)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Service) streamHTTP(w http.ResponseWriter, r *http.Request, id requestIdentity) {
	raw, err := s.openStream(r.Context(), id.owner, id.session, r.PathValue("lease"), id.agent.AgentID, id.agent.AgentVersion)
	if err != nil {
		respond(w, nil, err)
		return
	}
	scope, _ := wire.DesktopPermission("stream")
	s.serveStream(w, r, id, raw, scope)
}

func (s *Service) serveStream(w http.ResponseWriter, r *http.Request, id requestIdentity, raw io.ReadWriteCloser, scope string) {
	defer raw.Close()
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"binary"}})
	if err != nil {
		return
	}
	defer ws.CloseNow()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	conn := websocket.NetConn(ctx, ws, websocket.MessageBinary)
	defer conn.Close()
	ws.SetReadLimit(1 << 20)
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(raw, conn)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(conn, raw)
		done <- struct{}{}
	}()
	var recheck <-chan time.Time
	if id.authority != nil {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		recheck = ticker.C
	}
	pending := 2
active:
	for {
		select {
		case <-done:
			pending--
			break active
		case <-ctx.Done():
			break active
		case <-recheck:
			if id.caller == identity.Gateway {
				err = id.verifyControl(ctx, scope)
			} else {
				var claims identity.Claims
				claims, err = id.authority.VerifyPassport(id.passport, id.owner, id.session, scope)
				if err == nil && claims.Act == nil {
					err = api.ErrForbidden
				}
				if err == nil {
					err = id.check(ctx, id.owner, *claims.Act)
				}
			}
			if err != nil {
				break active
			}
		}
	}
	cancel()
	_ = ws.CloseNow()
	_ = raw.Close()
	for range pending {
		<-done
	}
}
