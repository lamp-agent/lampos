package identity

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

func TestChaosPublicTrustIndependentFromWorkloadKeys(t *testing.T) {
	auth := authorities(t)
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, public, err := NewChaosSigner("incident-drill", private)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewChaosVerifier(public, auth[Gateway])
	if err != nil {
		t.Fatal(err)
	}
	origin, _ := traffic.ForOwner("drill_red", "drill_tester")
	grant := ChaosGrant{Compartment: origin, FaultRules: []string{"llm.http_503"}}
	token, err := signer.MintChaosToken(grant, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = verifier.VerifyChaosToken(token, origin); err != nil {
		t.Fatal(err)
	}
	liveToken, err := auth[Gateway].MintChaosToken(grant, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = verifier.VerifyChaosToken(liveToken, origin); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted live gateway signer", err)
	}
	if _, err = NewChaosVerifier(public, signer); err == nil {
		t.Fatal("accepted reused live key")
	}
	wrongDescriptor := bytes.Replace(public, []byte("incident-drill"), []byte("other-kid"), 1)
	if _, err = NewChaosVerifier(wrongDescriptor, signer); err == nil {
		t.Fatal("accepted reused live key under another key ID")
	}
	access, err := signer.MintAccess(api.Scope{TenantID: "tenant", UserID: "user"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth[Gateway].VerifyAccess(access); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("drill key accepted as a live access signer", err)
	}
	if err := auth[Gateway].Reload("other-kid", private, wrongDescriptor); err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyChaosToken(token, origin); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted drill key added to workload trust set after startup", err)
	}
}

func TestChaosRejectsOverlapWithAnotherServiceIssuer(t *testing.T) {
	gateway := testKey(t, Gateway, "gateway")
	runtime := testKey(t, Runtime, "runtime")
	deployment, err := NewAuthority(Gateway, gateway.pub.Kid, gateway.private, rotationJWKS(t, gateway, runtime))
	if err != nil {
		t.Fatal(err)
	}
	_, pins, err := NewChaosSigner("drill", runtime.private)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewChaosVerifier(pins, deployment); err == nil {
		t.Fatal("accepted runtime's key as a drill signer")
	}
}

func TestScopedChaosCredential(t *testing.T) {
	authorities := authorities(t)
	issuer, verifier := authorities[Gateway], authorities[Runtime]
	origin, err := traffic.ForOwner("app.drill_shop", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	issued := time.Now().UTC().Truncate(time.Second)
	issuer.now = func() time.Time { return issued }
	verifier.now = issuer.now
	rules := []string{"storage.valkey_unavailable"}
	grant := ChaosGrant{Compartment: origin, FaultRules: rules}
	raw, err := issuer.MintChaosToken(grant, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	rules[0] = "runtime.abort_model_saved"
	g, err := verifier.VerifyChaosToken(raw, origin)
	if err != nil || g.Compartment != origin || len(g.FaultRules) != 1 || g.FaultRules[0] != "storage.valkey_unavailable" ||
		!g.ExpiresAt.Equal(issued.Add(time.Minute)) || g.VerifiedDeadline().IsZero() {
		t.Fatal(g, err)
	}
	for _, o := range []api.Scope{{TenantID: "app.drill_other", UserID: "drill_user"}, {TenantID: "app.drill_shop", UserID: "drill_other"}, {TenantID: "app.shop", UserID: "alice"}} {
		other, _ := traffic.ForOwner(o.TenantID, o.UserID)
		if _, err := verifier.VerifyChaosToken(raw, other); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("rebound signed token", other, err)
		}
	}
	if _, err := verifier.MintChaosToken(grant, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("runtime signed activation", err)
	}
	if _, err := issuer.MintChaosToken(grant, ChaosTokenTTL+time.Second); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("issued long-lived activation", err)
	}
	grant.FaultRules = []string{"undefined"}
	if _, err := issuer.MintChaosToken(grant, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted unknown fault", err)
	}
	grant.FaultRules = []string{"llm.http_503", "llm.http_503"}
	if _, err := issuer.MintChaosToken(grant, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted duplicate rule", err)
	}
	workload, err := issuer.MintWorkload(Runtime)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyChaosToken(workload, origin); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted workload as activation", err)
	}
	if _, err := verifier.VerifyWorkload(raw, Gateway); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted drill token as workload", err)
	}
	verifier.now = func() time.Time { return g.ExpiresAt }
	if _, err := verifier.VerifyChaosToken(raw, origin); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted expired activation", err)
	}
}

func TestRecoveredAndDelegatedPassportKeepsShadowOrigin(t *testing.T) {
	keys := authorities(t)
	scope := api.Scope{TenantID: "drill_shop", UserID: "drill_user"}
	parent, err := AgentRootGrant(scope, "dot", "primary", api.DefaultAgentID, 1, []string{"tool:read"}, 2)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := parent.GrantSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	other := bytes.Replace(snapshot, []byte(`"traffic_class":"DRILL_SHADOW"`), []byte(`"traffic_class":"LIVE"`), 1)
	if _, err := RestoreParentGrant(other, scope, "dot", "primary"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted forged persisted class", err)
	}
	parent, err = RestoreParentGrant(snapshot, scope, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	parent.TrafficClass, parent.DrillID = traffic.Live, ""
	spec := DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "run", LeaseEpoch: 1, Scopes: []string{"tool:read"}}
	check := func(context.Context, api.Scope, Actor) error { return nil }
	bound, stop, err := keys[Runtime].BindAgentPassport(t.Context(), parent, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	c, ok := traffic.FromContext(bound)
	if !ok || c.Class != traffic.DrillShadow || c.DrillID != "drill_shop" {
		t.Fatal(c)
	}
	raw, _, err := PassportFromContext(bound)
	if err != nil {
		t.Fatal(err)
	}
	verified, err := keys[Computerd].VerifyPassport(raw, scope, spec.SessionID, "tool:read")
	if err != nil || verified.TrafficClass != c.Class || verified.DrillID != c.DrillID {
		t.Fatal(verified, err)
	}
	snap, err := SnapshotParentGrant(bound)
	if err != nil {
		t.Fatal(err)
	}
	child, err := RestoreParentGrant(snap, scope, "dot", "primary")
	if err != nil {
		t.Fatal(err)
	}
	spec.ParentSessionID, spec.SessionID, spec.RunID = "primary", "task", "run2"
	raw, _, err = keys[Runtime].MintAgentPassport(bound, child, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	verified, err = keys[Computerd].VerifyPassport(raw, scope, "task", "tool:read")
	if err != nil || verified.TrafficClass != c.Class || verified.DrillID != c.DrillID {
		t.Fatal(verified, err)
	}
	var restored grantData
	if json.Unmarshal(snap, &restored) != nil || restored.compartment() != c {
		t.Fatal("takeover lost compartment")
	}
	live, _ := traffic.ForOwner("tenant", "user")
	mixed, _ := traffic.WithContext(t.Context(), live)
	if _, _, err := keys[Runtime].MintAgentPassport(mixed, child, spec, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("delegated shadow grant on live request", err)
	}
	if _, err := keys[Runtime].MintRemotePassport(bound, scope, "primary", "", api.DefaultAgentID, 1, "read", "https://orders.invalid"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("delegated a business credential to the shadow", err)
	}
	if _, err := keys[Gateway].MintUserControl(scope, "primary", api.DefaultAgentID, 1, []string{"computer:personal:wake"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("authorized a shadow to wake a persistent workspace", err)
	}
}
