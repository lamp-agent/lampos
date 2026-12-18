package evalhost

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// EvalHandsAuthority belongs to a single trusted evaluation runner. Only the
// lease check is reachable over HTTP. Trial creation and signing stay local.
type EvalHandsAuthority struct {
	signer        *identity.Authority
	mu            sync.Mutex
	trials        map[evalTrialKey]evalHandsTrial
	nextEpoch     uint64
	closed        bool
	idle, maximum time.Duration
	now           func() time.Time
}

type evalTrialKey struct {
	owner        api.Scope
	session, run string
}

type evalHandsTrial struct {
	agent                                     eval.AgentTarget
	dot                                       string
	candidateEpoch, graderEpoch, cleanupEpoch uint64
	closing                                   bool
	actionScopes                              map[string]bool
	checkCurrent                              func(context.Context) error
	expires, deadline                         time.Time
}

func OpenEvalHandsAuthority(idle, maximum time.Duration) (*EvalHandsAuthority, error) {
	if idle < time.Second || idle > maximum || maximum > 24*time.Hour {
		return nil, errors.New("invalid evaluation lease lifetimes")
	}
	a, err := identity.LoadAuthority(identity.Runtime)
	if err != nil {
		return nil, err
	}
	return &EvalHandsAuthority{signer: a, trials: make(map[evalTrialKey]evalHandsTrial), idle: idle, maximum: maximum, now: time.Now}, nil
}

// OpenTrial creates a standalone benchmark fixture without a registry target.
func (a *EvalHandsAuthority) OpenTrial(ctx context.Context) (api.Scope, string, string, error) {
	b := eval.DesktopBinding{Owner: api.Scope{TenantID: "lamp-eval", UserID: "osworld"}, DotID: "eval-dot-" + newUUID(), SessionID: "eval-session-" + newUUID(), RunID: "eval-run-" + newUUID(),
		AgentTarget: eval.AgentTarget{AgentID: api.DefaultAgentID, AgentVersion: 1}, Tools: []string{"computer_exec", "computer_terminal", "computer_browser_snapshot", "computer_browser_click", "computer_browser_type"}}
	if err := a.addTrial(ctx, b); err != nil {
		return api.Scope{}, "", "", err
	}
	return b.Owner, b.SessionID, b.RunID, nil
}

// OpenAgentTrial registers the canonical desktop binding supplied by the native harness.
func (a *EvalHandsAuthority) OpenAgentTrial(ctx context.Context, b eval.DesktopBinding) error {
	if b.CheckCurrent == nil {
		return api.ErrForbidden
	}
	if err := b.CheckCurrent(ctx); err != nil {
		return err
	}
	return a.addTrial(ctx, b)
}

func (a *EvalHandsAuthority) addTrial(ctx context.Context, b eval.DesktopBinding) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.Owner.Validate() != nil || !wire.ValidSessionID(b.SessionID) || !wire.ValidSessionID(b.RunID) || !wire.ValidSessionID(b.DotID) || !api.ValidAgentID(b.AgentID) || b.AgentVersion < 1 {
		return api.ErrInvalid
	}
	scopes := make(map[string]bool, len(b.Tools))
	for _, tool := range b.Tools {
		scope := wire.EvalToolScope(tool)
		if scope == "" {
			return api.ErrInvalid
		}
		scopes[scope] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	for key, lease := range a.trials {
		if !now.Before(lease.expires) {
			delete(a.trials, key)
		}
	}
	if a.closed || len(a.trials) >= 1024 {
		return errors.New("evaluation lease capacity unavailable")
	}
	key := evalTrialKey{b.Owner, b.SessionID, b.RunID}
	if _, ok := a.trials[key]; ok {
		return api.ErrConflict
	}
	a.nextEpoch += 3
	a.trials[key] = evalHandsTrial{
		agent: b.AgentTarget, dot: b.DotID, candidateEpoch: a.nextEpoch - 2, graderEpoch: a.nextEpoch - 1, cleanupEpoch: a.nextEpoch,
		actionScopes: scopes, checkCurrent: b.CheckCurrent, expires: now.Add(a.idle), deadline: now.Add(a.maximum),
	}
	return nil
}

// BeginClose revokes evaluation actions before disposal. On a lost response,
// only the cleanup identity remains available to retry until the trial expires.
func (a *EvalHandsAuthority) BeginClose(owner api.Scope, q wire.EvalCloseRequest) (func(), error) {
	key := evalTrialKey{owner, q.SessionID, q.RunID}
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.trials[key]
	if !ok || a.closed || !a.now().Before(t.expires) || t.agent.AgentID != q.AgentID || t.agent.AgentVersion != q.AgentVersion {
		return nil, api.ErrForbidden
	}
	t.closing = true
	a.trials[key] = t
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if current, ok := a.trials[key]; ok && current.cleanupEpoch == t.cleanupEpoch {
			delete(a.trials, key)
		}
	}, nil
}

func (a *EvalHandsAuthority) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	clear(a.trials)
}

func (a *EvalHandsAuthority) trial(key evalTrialKey, renewEpoch uint64) (evalHandsTrial, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.trials[key]
	now := a.now()
	if !ok || a.closed || !now.Before(t.expires) {
		return evalHandsTrial{}, api.ErrForbidden
	}
	if renewEpoch != 0 {
		if renewEpoch != t.candidateEpoch {
			return evalHandsTrial{}, api.ErrForbidden
		}
		t.expires = now.Add(a.idle)
		if t.expires.After(t.deadline) {
			t.expires = t.deadline
		}
		a.trials[key] = t
	}
	return t, nil
}

func (a *EvalHandsAuthority) check(ctx context.Context, owner api.Scope, actor identity.Actor) error {
	key := evalTrialKey{owner, actor.SessionID, actor.RunID}
	t, err := a.trial(key, 0)
	if err != nil || actor.AgentID != t.agent.AgentID || actor.AgentVersion != t.agent.AgentVersion {
		return api.ErrForbidden
	}
	switch actor.LeaseEpoch {
	case t.cleanupEpoch:
		return nil
	case t.graderEpoch:
		if t.closing {
			return api.ErrForbidden
		}
		return nil
	case t.candidateEpoch:
		if t.closing {
			return api.ErrForbidden
		}
		if t.checkCurrent != nil {
			if err := t.checkCurrent(ctx); err != nil {
				return err
			}
			current, err := a.trial(key, 0)
			if err != nil || current.closing || current.candidateEpoch != actor.LeaseEpoch {
				return api.ErrForbidden
			}
		}
		return nil
	default:
		return api.ErrForbidden
	}
}

func (a *EvalHandsAuthority) Sign(ctx context.Context, owner api.Scope, session string, h http.Header) error {
	intent, ok := wire.EvalIntentFrom(ctx)
	if !ok {
		return api.ErrForbidden
	}
	return a.signIntent(ctx, owner, session, intent, h)
}

func (a *EvalHandsAuthority) signIntent(ctx context.Context, owner api.Scope, session string, intent wire.EvalIntent, h http.Header) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := evalTrialKey{owner, session, intent.RunID}
	t, err := a.trial(key, 0)
	if err != nil || intent.AgentID != t.agent.AgentID || intent.AgentVersion != t.agent.AgentVersion {
		return api.ErrForbidden
	}
	epoch := t.candidateEpoch
	switch intent.Scope {
	case wire.ScopeEvalProbe:
		epoch = t.graderEpoch
	case wire.ScopeEvalClose:
		epoch = t.cleanupEpoch
	case wire.ScopeEvalSetup:
	default:
		if !t.actionScopes[intent.Scope] {
			return api.ErrForbidden
		}
	}
	scopes := []string{intent.Scope}
	parent, err := identity.AgentRootGrant(owner, t.dot, session, t.agent.AgentID, t.agent.AgentVersion, scopes, 0)
	if err != nil {
		return err
	}
	pass, _, err := a.signer.MintAgentPassport(ctx, parent, identity.DelegationSpec{AgentID: t.agent.AgentID, AgentVersion: t.agent.AgentVersion, DotID: t.dot, RunID: intent.RunID, SessionID: session, LeaseEpoch: epoch, Scopes: scopes}, a.check)
	if err != nil {
		return err
	}
	if _, err = a.trial(key, t.candidateEpoch); err != nil {
		return err
	}
	workload, err := a.signer.MintWorkload(identity.Computerd)
	if err != nil {
		return err
	}
	h.Set("Authorization", "Bearer "+workload)
	h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(session)))
	h.Set(identity.PassportHeader, pass)
	return nil
}

func (a *EvalHandsAuthority) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/lamp/runtime/v1/CheckLease", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := a.signer.VerifyWorkload(raw, identity.Computerd); !ok || err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var q identity.LeaseProbe
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 8192), &q) != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if q.ControlScope != "" || q.ReleaseOnly || a.check(r.Context(), q.Owner, q.Actor()) != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct{}{})
	})
	return mux
}
