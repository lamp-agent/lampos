package evalhost

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestEvalHandsLeaseIdleAndAbsoluteLimits(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Now()
	a := &EvalHandsAuthority{signer: keys[identity.Runtime], trials: map[evalTrialKey]evalHandsTrial{}, idle: time.Minute, maximum: 2 * time.Minute, now: func() time.Time { return clock }}
	ctx := context.Background()
	owner, s, r, err := a.OpenTrial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, idle, unused, err := a.OpenTrial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	intent := wire.EvalIntent{Scope: wire.ScopeEvalProbe, RunID: r, AgentID: api.DefaultAgentID, AgentVersion: 1}
	for i := 0; i < 2; i++ {
		clock = clock.Add(50 * time.Second)
		h := http.Header{}
		if err = a.signIntent(ctx, owner, s, intent, h); err != nil {
			t.Fatal(err)
		}
		claims, err := keys[identity.Computerd].VerifyPassport(h.Get(identity.PassportHeader), owner, s, wire.ScopeEvalProbe)
		if err != nil || claims.Act.RunID != r || claims.Act.LeaseEpoch == 0 || claims.Allows(wire.ScopeEvalSetup) || claims.Allows("computer:personal:exec") {
			t.Fatal("incorrect trial grant", err)
		}
	}
	if err = a.check(ctx, owner, identity.Actor{AgentID: api.DefaultAgentID, AgentVersion: 1, RunID: unused, SessionID: idle, LeaseEpoch: 1}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("idle trial accepted", err)
	}
	if err = a.signIntent(ctx, owner, idle, wire.EvalIntent{Scope: wire.ScopeEvalProbe, RunID: unused, AgentID: api.DefaultAgentID, AgentVersion: 1}, http.Header{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("idle trial was revived", err)
	}
	clock = clock.Add(20 * time.Second)
	if err = a.signIntent(ctx, owner, s, intent, http.Header{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("trial exceeded absolute lifetime", err)
	}
	_, next, nextRun, err := a.OpenTrial(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a.Close()
	if err = a.check(ctx, owner, identity.Actor{AgentID: api.DefaultAgentID, AgentVersion: 1, RunID: nextRun, SessionID: next, LeaseEpoch: 1}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("closed authority accepted trial", err)
	}
}

func TestEvalCandidateLeaseRevokesActionsAndPreservesIsolatedGradingAndCleanup(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	a := &EvalHandsAuthority{signer: keys[identity.Runtime], trials: map[evalTrialKey]evalHandsTrial{}, idle: time.Minute, maximum: time.Hour, now: time.Now}
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "candidate-user"}
	installed := true
	b := eval.DesktopBinding{Owner: owner, DotID: "canonical-dot", SessionID: "canonical-session", RunID: "durable-eval-run", AgentTarget: eval.AgentTarget{AgentID: "read-agent", AgentVersion: 7},
		Tools: []string{"computer_terminal"}, CheckCurrent: func(context.Context) error {
			if !installed {
				return api.ErrForbidden
			}
			return nil
		}}
	if err = a.OpenAgentTrial(ctx, b); err != nil {
		t.Fatal(err)
	}
	intent := wire.EvalIntent{AgentID: b.AgentID, AgentVersion: b.AgentVersion, RunID: b.RunID}
	sign := func(scope string) (identity.Claims, error) {
		h := http.Header{}
		intent.Scope = scope
		if err := a.signIntent(ctx, owner, b.SessionID, intent, h); err != nil {
			return identity.Claims{}, err
		}
		return keys[identity.Computerd].VerifyPassport(h.Get(identity.PassportHeader), owner, b.SessionID, scope)
	}
	read := wire.EvalToolScope("computer_terminal")
	claims, err := sign(read)
	if err != nil || claims.Act == nil || claims.Act.DotID != b.DotID || claims.AgentID != b.AgentID || claims.AgentVersion != 7 ||
		len(claims.Scopes) != 1 || claims.Allows(wire.ScopeEvalProbe) || claims.Allows("computer:personal:exec") {
		t.Fatalf("bad read passport: %v", err)
	}
	for _, scope := range []string{wire.EvalToolScope("computer_exec"), wire.EvalToolScope("computer_browser_snapshot"), "computer:personal:desktop"} {
		if _, err = sign(scope); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("issued unauthorized scope %s: %v", scope, err)
		}
	}
	installed = false
	if err = a.check(ctx, owner, *claims.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("old token retained access: %v", err)
	}
	if _, err = sign(read); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("issued new token after revocation: %v", err)
	}
	if _, err = sign(wire.ScopeEvalSetup); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("opened sandbox after revocation: %v", err)
	}
	grade, err := sign(wire.ScopeEvalProbe)
	if err != nil || grade.Allows(read) || grade.Allows(wire.ScopeEvalSetup) {
		t.Fatalf("grader exceeded its authority: %v", err)
	}
	closeReq := wire.EvalCloseRequest{AgentID: b.AgentID, AgentVersion: 7, SessionID: b.SessionID, RunID: b.RunID}
	finish, err := a.BeginClose(owner, closeReq)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.check(ctx, owner, *grade.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("grader remained active during cleanup: %v", err)
	}
	cleanup, err := sign(wire.ScopeEvalClose)
	if err != nil || cleanup.Allows(read) || cleanup.Allows(wire.ScopeEvalProbe) {
		t.Fatalf("cleanup exceeded its authority: %v", err)
	}
	finish()
	if err = a.check(ctx, owner, *cleanup.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("closed trial accepted its cleanup token: %v", err)
	}
}
