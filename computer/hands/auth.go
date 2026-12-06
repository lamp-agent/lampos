package hands

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// MaxRequestHeaderBytes allows one full passport plus the service workload
// credential and the scoped routing headers.
const MaxRequestHeaderBytes = identity.MaxCredentialBytes + (8 << 10)

type requestSessionKey struct{}

func requestSession(ctx context.Context) string {
	id, _ := ctx.Value(requestSessionKey{}).(string)
	return id
}

type requestIdentity struct {
	owner                     api.Scope
	caller, session, passport string
	authority                 *identity.Authority
	agent                     identity.Claims
	check                     LeaseChecker
}

func authenticate(r *http.Request, token string, authority *identity.Authority) (requestIdentity, int) {
	id, status := authenticateWorkload(r, token, authority)
	if status != 0 || authority == nil {
		return id, status
	}
	var err error
	if id.caller == identity.Runtime {
		id.agent, err = authority.VerifyPassport(id.passport, id.owner, id.session, "")
	} else {
		id.agent, err = authority.UserControlClaims(id.passport, id.owner, id.session)
	}
	if err != nil {
		return id, http.StatusForbidden
	}
	return id, 0
}

// authenticateWorkload authenticates the caller and decodes the binding.
// Each route must additionally verify its own credential kind.
func authenticateWorkload(r *http.Request, token string, authority *identity.Authority) (requestIdentity, int) {
	id := requestIdentity{authority: authority}
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || bearer == "" {
		return id, http.StatusUnauthorized
	}
	if authority == nil {
		got, want := sha256.Sum256([]byte(bearer)), sha256.Sum256([]byte(token))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			return id, http.StatusUnauthorized
		}
	} else {
		var err error
		id.caller, err = authority.VerifyWorkload(bearer, identity.Gateway, identity.Runtime)
		if err != nil {
			return id, http.StatusUnauthorized
		}
	}
	var valid bool
	id.owner, valid = requestOwner(r)
	if !valid {
		return id, http.StatusBadRequest
	}
	// The shared computer host owns persistent workspaces and physical
	// devices. A drill can use its private simulator only.
	if err := traffic.RequireLive(r.Context(), id.owner.TenantID, id.owner.UserID); err != nil {
		return id, http.StatusForbidden
	}
	session, err := base64.RawURLEncoding.DecodeString(r.Header.Get(wire.SessionHeader))
	if err != nil || (authority != nil || len(session) > 0) && !wire.ValidSessionID(string(session)) {
		return id, http.StatusForbidden
	}
	id.session = string(session)
	if authority == nil {
		return id, 0
	}
	id.passport = r.Header.Get(identity.PassportHeader)
	if id.passport == "" {
		return id, http.StatusForbidden
	}
	return id, 0
}

func (id requestIdentity) checkSession(w http.ResponseWriter, session string) bool {
	if id.session != "" && session != id.session {
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	}
	return true
}

func (id requestIdentity) bindAgent(w http.ResponseWriter, name *string, version *int) bool {
	agent, v, err := api.NormalizeAgentRef(*name, *version)
	if err != nil {
		http.Error(w, "invalid agent", http.StatusBadRequest)
		return false
	}
	if id.authority != nil {
		if agent != id.agent.AgentID || v != id.agent.AgentVersion {
			http.Error(w, "forbidden", http.StatusForbidden)
			return false
		}
	}
	*name, *version = agent, v
	return true
}

func (id requestIdentity) verifyControl(ctx context.Context, scope string) error {
	if id.authority == nil {
		return nil
	}
	if id.caller != identity.Gateway || id.check == nil {
		return api.ErrForbidden
	}
	if err := id.authority.VerifyUserControl(id.passport, id.owner, id.session, id.agent.AgentID, id.agent.AgentVersion, scope); err != nil {
		return api.ErrForbidden
	}
	return id.check(identity.ManualControlContext(ctx, scope), id.owner, identity.Actor{SessionID: id.session, AgentID: id.agent.AgentID, AgentVersion: id.agent.AgentVersion})
}

func (id requestIdentity) allowMaintenance(ctx context.Context, w http.ResponseWriter, scope string) bool {
	if err := id.verifyControl(ctx, scope); err == nil {
		return true
	} else {
		respond(w, nil, err)
	}
	return false
}

func (id requestIdentity) allow(w http.ResponseWriter, scope string) bool {
	if id.authority == nil {
		return true
	}
	if scope != "" && id.caller == identity.Runtime && id.agent.Allows(scope) {
		return true
	}
	http.Error(w, "forbidden", http.StatusForbidden)
	return false
}

func (id requestIdentity) allowScript(w http.ResponseWriter, lane, skill, digest string) bool {
	return id.allow(w, wire.ScriptPermission(lane)) && id.allow(w, "tool:run_skill_script") &&
		id.allow(w, "skill:"+skill) && id.allow(w, wire.SkillBundlePermission(lane, skill, digest))
}

// A trace is evidence for one leased run. Never choose its owner from a model
// argument, or let an inner request replace the durable job's operation key.
func (id requestIdentity) bindBrowser(w http.ResponseWriter, run, op *string, jobKey string) bool {
	if id.authority != nil {
		if id.caller != identity.Runtime || id.agent.Act == nil || id.agent.Act.RunID == "" ||
			(*run != "" && *run != id.agent.Act.RunID) || !id.agent.Allows("computer:personal:browser") {
			http.Error(w, "forbidden", http.StatusForbidden)
			return false
		}
		*run = id.agent.Act.RunID
	}
	if jobKey != "" {
		if *op != "" && *op != jobKey {
			http.Error(w, "forbidden", http.StatusForbidden)
			return false
		}
		*op = jobKey
	} else if *op == "" && *run != "" {
		*op = freshID()
	}
	return true
}

func (id requestIdentity) allowDesktop(ctx context.Context, w http.ResponseWriter, action string, inspection bool) bool {
	scope, manual := wire.DesktopPermission(action)
	if manual && id.caller == identity.Gateway {
		return id.allowMaintenance(ctx, w, scope)
	}
	if !id.allow(w, scope) {
		return false
	}
	if manual || id.authority == nil {
		return true
	}
	switch action {
	case "exec":
		if inspection && id.agent.Allows("tool:computer_terminal") {
			return true
		}
		return id.allow(w, "tool:computer_exec")
	case "install":
		return id.allow(w, "tool:computer_install")
	case wire.DesktopSnapshotAction, wire.DesktopInputAction:
		return id.allow(w, "tool:computer_"+action)
	default:
		return id.allow(w, "tool:computer_browser_"+action)
	}
}

func (id requestIdentity) jobContext(ctx context.Context) context.Context {
	if id.authority != nil {
		ctx = withJobRun(ctx, id.agent.Act.RunID)
		return context.WithValue(ctx, jobWatchKey{}, jobWatch{check: id.check, actor: *id.agent.Act})
	}
	return ctx
}

func requestOwner(r *http.Request) (api.Scope, bool) {
	tenant, e1 := base64.RawURLEncoding.DecodeString(r.Header.Get("X-Lamp-Tenant"))
	user, e2 := base64.RawURLEncoding.DecodeString(r.Header.Get("X-Lamp-User"))
	o := api.Scope{TenantID: string(tenant), UserID: string(user)}
	return o, e1 == nil && e2 == nil && o.Validate() == nil
}
