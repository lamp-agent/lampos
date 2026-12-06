package identity

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

var owner = api.Scope{TenantID: "rack", UserID: "alice"}

func authorities(t *testing.T) map[string]*Authority {
	t.Helper()
	authorities, err := NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	return authorities
}

func TestTokenPurposesWorkloadRolesAndAudiences(t *testing.T) {
	auth := authorities(t)
	gateway, runtime, hands := auth[Gateway], auth[Runtime], auth[Computerd]
	caller, err := gateway.MintWorkload(Runtime)
	if err != nil {
		t.Fatal(err)
	}
	if role, err := runtime.VerifyWorkload(caller, Gateway, Realtime); err != nil || role != Gateway {
		t.Fatal(role, err)
	}
	if _, err := hands.VerifyWorkload(caller, Gateway); err == nil {
		t.Fatal("accepted different audience")
	}
	if _, err := runtime.VerifyWorkload(caller, Computerd); err == nil {
		t.Fatal("accepted forbidden caller")
	}
	if _, err := runtime.VerifyWorkload(caller); err == nil {
		t.Fatal("accepted without an authorized caller")
	}
	user, err := gateway.MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := gateway.VerifyAccess(user); err != nil || other != owner {
		t.Fatal(other, err)
	}
	if _, err := runtime.MintAccess(owner); err == nil {
		t.Fatal("runtime minted a user access token")
	}
	if _, err := gateway.VerifyWorkload(user, Gateway); err == nil {
		t.Fatal("user access accepted for workload RPC")
	}
	if _, err := gateway.VerifyAccess(caller); err == nil {
		t.Fatal("workload accepted for public access")
	}
	raw, err := gateway.MintUserControl(owner, "primary", "computer-operator", 3, []string{"computer:personal:desktop"})
	if err != nil {
		t.Fatal(err)
	}
	if err := hands.VerifyUserControl(raw, owner, "primary", "computer-operator", 3, "computer:personal:desktop"); err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []struct {
		id       string
		revision int
	}{{"computer-operator", 2}, {"another-agent", 3}, {"", 0}} {
		if err := hands.VerifyUserControl(raw, owner, "primary", wrong.id, wrong.revision, "computer:personal:desktop"); err == nil {
			t.Fatal("accepted wrong manual actor", wrong)
		}
	}
	if _, err := gateway.MintUserControl(owner, "primary", "", 0, []string{"computer:personal:desktop"}); err == nil {
		t.Fatal("issued unbound manual credential")
	}
	for _, scope := range []string{"computer:personal:*", "computer:personal:exec", "computer:ephemeral:exec"} {
		if _, err := gateway.MintUserControl(owner, "primary", "computer-operator", 3, []string{scope}); err == nil {
			t.Fatal("granted", scope)
		}
	}
	if _, err := hands.VerifyPassport(raw, owner, "primary", ""); err == nil {
		t.Fatal("manual credential accepted as agent passport")
	}
	if err := hands.VerifyUserControl(raw, api.Scope{TenantID: "other", UserID: owner.UserID}, "primary", "computer-operator", 3, "computer:personal:desktop"); err == nil {
		t.Fatal("accepted wrong owner")
	}
	if err := hands.VerifyUserControl(raw, owner, "other", "computer-operator", 3, "computer:personal:desktop"); err == nil {
		t.Fatal("accepted wrong session")
	}
	if err := hands.VerifyUserControl(raw, owner, "primary", "computer-operator", 3, "computer:personal:pause"); err == nil {
		t.Fatal("accepted wrong capability")
	}
	now := time.Now()
	gateway.now = func() time.Time { return now.Add(AccessTTL + time.Second) }
	if _, err := gateway.VerifyAccess(user); err == nil {
		t.Fatal("expired access accepted")
	}
	// Possession of another legitimate service's key cannot impersonate the gateway.
	raw, _, err = runtime.sign(access, Gateway, Claims{Subject: owner.UserID, TenantID: owner.TenantID}, AccessTTL)
	if err != nil {
		t.Fatal(err)
	}
	gateway.now = time.Now
	if _, err := gateway.VerifyAccess(raw); err == nil {
		t.Fatal("accepted the wrong signing role")
	}
}

func TestAuthorityLoadingAndPublicRotation(t *testing.T) {
	old := authorities(t)[Gateway]
	next := authorities(t)[Gateway]
	makeKey := func(a *Authority, kid, role string) jwk {
		return jwk{Kid: kid, Kty: "OKP", Crv: "Ed25519", Iss: service(role), X: b64.EncodeToString(a.keys.current.Load().private.Public().(ed25519.PublicKey))}
	}
	keys := []jwk{makeKey(old, Gateway, Gateway), makeKey(next, "v2", Gateway)}
	js := func(keys []jwk) []byte {
		b, err := json.Marshal(map[string]any{"keys": keys})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	path := filepath.Join(t.TempDir(), "jwks.json")
	if err := os.WriteFile(path, js(keys), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", path)
	t.Setenv("LAMP_GATEWAY_ED25519_SEED", b64.EncodeToString(next.keys.current.Load().private.Seed()))
	t.Setenv("LAMP_GATEWAY_KEY_ID", "v2")
	rotated, err := LoadAuthority(Gateway)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := old.MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rotated.VerifyAccess(raw); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]jwk{
		{keys[0], makeKey(old, "runtime-key", Runtime)},
		{keys[0], keys[0]},
		{makeKey(old, Gateway, Runtime)},
	} {
		if _, err := NewAuthority(Gateway, Gateway, old.keys.current.Load().private, js(invalid)); err == nil {
			t.Fatal("accepted ambiguous or misbound public key")
		}
	}
}

func TestWorkloadClockSkewDoesNotExtendExpiry(t *testing.T) {
	keys := authorities(t)
	issuer, verifier := keys[Gateway], keys[Runtime]
	issued := time.Unix(1000000, 0)
	issuer.now = func() time.Time { return issued }
	raw, err := issuer.MintWorkload(Runtime)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		offset time.Duration
		accept bool
	}{
		{-issuedAtSkew, true}, {-issuedAtSkew - time.Second, false}, {workloadTTL - time.Second, true}, {workloadTTL, false},
	} {
		verifier.now = func() time.Time { return issued.Add(tc.offset) }
		_, err := verifier.VerifyWorkload(raw, Gateway)
		if (err == nil) != tc.accept {
			t.Fatalf("clock offset %s: %v", tc.offset, err)
		}
	}
}

func TestPassportLineageAndScopeAttenuation(t *testing.T) {
	ctx := context.Background()
	auth := authorities(t)
	runtime, hands := auth[Runtime], auth[Computerd]
	root, err := AgentRootGrant(owner, "dot", "primary", api.DefaultAgentID, 1, []string{"computer:personal:*", "computer:ephemeral:exec"}, 2)
	if err != nil {
		t.Fatal(err)
	}
	check := func(_ context.Context, o api.Scope, a Actor) error {
		if o != owner || a.DotID != "dot" || a.LeaseEpoch != 4 {
			return api.ErrConflict
		}
		return nil
	}
	spec := DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "r0", LeaseEpoch: 4, Scopes: []string{"computer:personal:*"}}
	raw, parent, err := runtime.MintAgentPassport(ctx, root, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	if err := hands.VerifyUserControl(raw, owner, "primary", "computer-operator", 3, "computer:personal:wake"); err == nil {
		t.Fatal("agent token accepted for manual control")
	}
	spec = DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", ParentSessionID: "primary", SessionID: "task", RunID: "r1", LeaseEpoch: 4, Scopes: []string{"computer:personal:status"}}
	raw, child, err := runtime.MintAgentPassport(ctx, parent, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := hands.VerifyPassport(raw, owner, "task", "computer:personal:status")
	if err != nil || verified.Act.SpawnDepth != 1 || verified.Act.Act.RunID != "r0" || verified.Act.Act.SessionID != "primary" ||
		verified.Act.RunID != "r1" || verified.ExpiresAt != parent.ExpiresAt || verified.ExpiresAt-verified.IssuedAt > 300 {
		t.Fatal(verified, err)
	}
	for _, bad := range []struct {
		o              api.Scope
		session, scope string
	}{
		{api.Scope{TenantID: "other", UserID: "alice"}, "task", "computer:personal:status"},
		{owner, "primary", "computer:personal:status"}, {owner, "task", "computer:personal:exec"},
	} {
		if _, err := hands.VerifyPassport(raw, bad.o, bad.session, bad.scope); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	for _, change := range []func(*DelegationSpec){
		func(s *DelegationSpec) { s.DotID = "other" }, func(s *DelegationSpec) { s.ParentSessionID = "other" },
		func(s *DelegationSpec) { s.SessionID = "primary" }, func(s *DelegationSpec) { s.LeaseEpoch++ },
		func(s *DelegationSpec) { s.Scopes = []string{"computer:ephemeral:exec"} }, func(s *DelegationSpec) { s.Scopes = []string{"computer:*"} },
	} {
		bad := spec
		change(&bad)
		if _, _, err := runtime.MintAgentPassport(ctx, parent, bad, check); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	// Caller edits to the public inspection fields cannot broaden the authority.
	child.Scopes = []string{"computer:personal:*"}
	child.MaxSpawnDepth = 30
	spec.ParentSessionID, spec.SessionID, spec.RunID = "task", "grandchild", "r2"
	spec.Scopes = []string{"computer:personal:exec"}
	if _, _, err := runtime.MintAgentPassport(ctx, child, spec, check); err == nil {
		t.Fatal("broadened mutable parent")
	}
	spec.Scopes = nil
	_, grandchild, err := runtime.MintAgentPassport(ctx, child, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	spec.ParentSessionID, spec.SessionID, spec.RunID = "grandchild", "too-deep", "r3"
	if _, _, err := runtime.MintAgentPassport(ctx, grandchild, spec, check); err == nil {
		t.Fatal("exceeded maximum spawn depth")
	}
}

func TestLeaseRotationRevocationAndProtectedSnapshot(t *testing.T) {
	runtime := authorities(t)[Runtime]
	var unix atomic.Int64
	unix.Store(10000000)
	runtime.now = func() time.Time { return time.Unix(unix.Load(), 0) }
	timer := make(chan time.Time)
	scheduled := make(chan time.Duration, 2)
	runtime.after = func(d time.Duration) <-chan time.Time { scheduled <- d; return timer }
	var active atomic.Bool
	active.Store(true)
	refused := errors.New("lease lost")
	check := func(context.Context, api.Scope, Actor) error {
		if !active.Load() {
			return refused
		}
		return nil
	}
	parent, err := AgentRootGrant(owner, "dot", "primary", api.DefaultAgentID, 1, []string{"computer:personal:*"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	spec := DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "run", LeaseEpoch: 1, Scopes: []string{"computer:personal:status"}}
	ctx, stop, err := runtime.BindAgentPassport(context.Background(), parent, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	first, _, err := PassportFromContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := SnapshotParentGrant(ctx)
	if err != nil || strings.Contains(string(raw), "exp") || strings.Contains(string(raw), first) {
		t.Fatal("invalid stored ancestor grant", err)
	}
	if _, err := RestoreParentGrant(raw, owner, "dot", "other"); err == nil {
		t.Fatal("restored unrelated session")
	}
	recovered, err := RestoreParentGrant(raw, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	if d := <-scheduled; d != 4*time.Minute {
		t.Fatalf("first rotation %s", d)
	}
	unix.Add(240)
	timer <- runtime.now()
	select {
	case <-scheduled:
	case <-time.After(time.Second):
		t.Fatal("background rotation did not run")
	}
	second, session, err := PassportFromContext(ctx)
	if err != nil || session != "primary" || second == first {
		t.Fatal("rotation did not issue a new signed passport", err)
	}
	unix.Add(400)
	_, _, err = runtime.MintAgentPassport(context.Background(), recovered, DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", ParentSessionID: "primary", SessionID: "child", RunID: "child-run", LeaseEpoch: 2, Scopes: []string{"computer:personal:status"}}, check)
	if err != nil {
		t.Fatal("durable child could not resume after parent's token expiry", err)
	}
	active.Store(false)
	if _, _, err := PassportFromContext(ctx); !errors.Is(err, refused) {
		t.Fatalf("fenced worker obtained passport: %v", err)
	}
	if _, err := SnapshotParentGrant(ctx); !errors.Is(err, refused) {
		t.Fatal("fenced worker delegated authority", err)
	}
	timer <- runtime.now()
	select {
	case <-ctx.Done():
		if !errors.Is(context.Cause(ctx), refused) {
			t.Fatal(context.Cause(ctx))
		}
	case <-time.After(time.Second):
		t.Fatal("renewal did not invalidate the bound context")
	}
}

func TestManualChildUsesCanonicalParentAndCannotBorrowAnEndedBinding(t *testing.T) {
	runtime := authorities(t)[Runtime]
	root, err := AgentRootGrant(owner, "dot", "primary", api.DefaultAgentID, 1, []string{"computer:personal:status"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := root.GrantSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := RestoreParentGrant(snapshot, owner, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	spec := DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", ParentSessionID: "primary", SessionID: "manual", RunID: "new-run", LeaseEpoch: 1, Scopes: []string{"computer:personal:status"}}
	check := func(context.Context, api.Scope, Actor) error { return nil }
	_, child, err := runtime.MintAgentPassport(context.Background(), recovered, spec, check)
	if err != nil || child.Act.SpawnDepth != 1 || child.Act.Act.RunID != "" {
		t.Fatal(child, err)
	}
	if _, err := child.GrantSnapshot(); err == nil {
		t.Fatal("exported a bound grant without a lease check")
	}
	bound, stop, err := runtime.BindAgentPassport(context.Background(), recovered, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	detached := context.WithoutCancel(bound)
	stop()
	if !HasBoundPassport(detached) {
		t.Fatal("discarded the binding")
	}
	if _, _, err := PassportFromContext(detached); !errors.Is(err, context.Canceled) {
		t.Fatal("used an ended binding", err)
	}
}

func TestApplicationGrantRecoveryAndParentDeadline(t *testing.T) {
	now := time.Unix(1000000, 0)
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "app.shop", UserID: "alice"}
	scope := "computer:personal:status"
	root, err := AgentRootGrant(owner, "dot", "session", api.DefaultAgentID, 3, []string{scope}, 2)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := root.GrantSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := RestoreParentGrant(snapshot, owner, "dot", "session")
	if err != nil || recovered.AppID != "shop" || !recovered.Allows(scope) {
		t.Fatal("lost grant during recovery", err)
	}
	wrong := strings.Replace(string(snapshot), `"app_id":"shop"`, `"app_id":"elsewhere"`, 1)
	if _, err = RestoreParentGrant([]byte(wrong), owner, "dot", "session"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("restored mismatched app")
	}
	recovered.AppID = "mutable"
	spec := DelegationSpec{DotID: "dot", AgentID: api.DefaultAgentID, AgentVersion: 3, SessionID: "session", RunID: "parent", LeaseEpoch: 1, Scopes: []string{scope}}
	check := func(_ context.Context, o api.Scope, a Actor) error {
		if o != owner || a.LeaseEpoch != 1 {
			return api.ErrForbidden
		}
		return nil
	}
	raw, parent, err := keys[Runtime].MintAgentPassport(t.Context(), recovered, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := keys[Computerd].VerifyPassport(raw, owner, "session", scope)
	if err != nil || verified.AppID != "shop" || verified.UserID != "alice" || verified.Subject != verified.UserID || verified.ExpiresAt-now.Unix() != 300 {
		t.Fatal("incorrect app authorization", err)
	}
	forged := verified
	forged.AppID = "elsewhere"
	raw, _, err = keys[Runtime].sign(passport, Computerd, forged, PassportTTL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = keys[Computerd].VerifyPassport(raw, owner, "session", scope); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted signed owner/app mismatch")
	}
	now = now.Add(285 * time.Second)
	spec.ParentSessionID, spec.SessionID, spec.RunID = "session", "child", "child-run"
	_, child, err := keys[Runtime].MintAgentPassport(t.Context(), parent, spec, check)
	if err != nil || child.ExpiresAt != parent.ExpiresAt || child.ExpiresAt-child.IssuedAt != 15 || child.Act.Act.RunID != "parent" || child.AppID != "shop" {
		t.Fatal("child outlived or lost parent grant", err)
	}
	spec.LeaseEpoch = 2
	if _, _, err = keys[Runtime].MintAgentPassport(t.Context(), parent, spec, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted stale lease")
	}
}
