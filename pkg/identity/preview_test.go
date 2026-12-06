package identity

import (
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestPreviewCredentialAudienceExpiryAndIssuer(t *testing.T) {
	now := time.Now()
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	const aud = "https://preview.example.test"
	const sandbox = "sandbox-123"
	grant := PreviewGrant{Owner: owner, SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 3, SandboxID: sandbox, Port: 5173}
	token, exp, err := keys[Gateway].MintPreview(grant, aud)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := keys[Gateway].VerifyPreview(token, aud)
	if err != nil || claim.Owner() != owner || claim.PreviewPort != 5173 || claim.PreviewSandbox != sandbox || claim.AgentVersion != 3 {
		t.Fatal("claims", err)
	}
	parts := strings.Split(token, ".")
	sig, _ := b64.DecodeString(parts[2])
	sig[0] ^= 1
	parts[2] = b64.EncodeToString(sig)
	if _, err = keys[Gateway].VerifyPreview(strings.Join(parts, "."), aud); err == nil {
		t.Fatal("altered signature accepted")
	}
	if _, err = keys[Gateway].VerifyPreview(token, "https://preview.different.test"); err == nil {
		t.Fatal("wrong audience accepted")
	}
	if _, _, err = keys[Runtime].MintPreview(grant, aud); err == nil {
		t.Fatal("wrong issuer")
	}
	now = exp
	if _, err = keys[Gateway].VerifyPreview(token, aud); err == nil {
		t.Fatal("expired capability accepted")
	}
}

func TestPreviewCredentialRequiresBusinessActorAndSourceRun(t *testing.T) {
	keys, err := NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	const audience = "https://preview.example.test"
	grant := PreviewGrant{Owner: api.Scope{TenantID: "app.studio", UserID: "team"}, SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 2, SandboxID: "sandbox", Port: 5173}
	if _, _, err = keys[Gateway].MintPreview(grant, audience); err == nil {
		t.Fatal("unattributed app preview")
	}
	grant.ActorID, grant.ActorType = "reviewer", "HUMAN"
	raw, _, err := keys[Gateway].MintPreview(grant, audience)
	if err != nil {
		t.Fatal(err)
	}
	c, err := keys[Gateway].VerifyPreview(raw, audience)
	if err != nil || c.PreviewRunID != grant.RunID || c.ActorID != grant.ActorID || c.ActorType != grant.ActorType {
		t.Fatal("wrong preview source", err)
	}
	grant.RunID = ""
	if _, _, err = keys[Gateway].MintPreview(grant, audience); err == nil {
		t.Fatal("preview without source run")
	}
	grant.RunID, grant.Owner.TenantID = "run", "studio"
	if _, _, err = keys[Gateway].MintPreview(grant, audience); err == nil {
		t.Fatal("app attribution on native preview")
	}
}
