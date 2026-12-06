package identity

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

func TestEdgePassportBindsReadAndImmutableRunGrant(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "t1", UserID: "u1"}
	r := edge.Request{Owner: owner, DeviceID: "device", MountID: "mount", AgentID: "dot-default", AgentVersion: 3, SessionID: "s", RunID: "run", LeaseEpoch: 7, ToolCallID: "call-1", Operation: edge.Read, Path: "src/demo.go"}
	parent, err := AgentRootGrant(owner, "dot", "s", r.AgentID, r.AgentVersion, []string{edge.ScopeFor(edge.Read)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := func(ctx context.Context, o api.Scope, a Actor) error {
		if o != owner || a.RunID != "run" || a.LeaseEpoch != 7 {
			return api.ErrForbidden
		}
		return nil
	}
	issuer := keys[Runtime]
	spec := DelegationSpec{DotID: "dot", AgentID: r.AgentID, AgentVersion: r.AgentVersion, SessionID: r.SessionID, RunID: r.RunID, LeaseEpoch: r.LeaseEpoch, Scopes: parent.Scopes}
	_, leased, err := issuer.MintAgentPassport(t.Context(), parent, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := keys[Gateway].EdgePublicJWKS()
	if err != nil || strings.Contains(string(jwks), `"d":`) || strings.Contains(string(jwks), `"kid":"gateway"`) {
		t.Fatal("unexpected public key set", err)
	}
	verifier, err := NewEdgeVerifier(jwks)
	if err != nil {
		t.Fatal(err)
	}
	verifier.authority.now = func() time.Time { return now }
	if _, err := issuer.MintEdgePassport(t.Context(), parent, r, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unleased grant accepted", err)
	}
	if _, err := keys[Gateway].MintEdgePassport(t.Context(), leased, r, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("gateway can issue", err)
	}
	stale := func(context.Context, api.Scope, Actor) error { return api.ErrConflict }
	if _, err := issuer.MintEdgePassport(t.Context(), leased, r, stale); !errors.Is(err, api.ErrConflict) {
		t.Fatal("lease fence ignored", err)
	}
	r.Passport, err = issuer.MintEdgePassport(t.Context(), leased, r, check)
	if err != nil {
		t.Fatal(err)
	}
	c, err := verifier.VerifyEdgePassport(r)
	if err != nil || c.ExpiresAt != now.Add(EdgePassportTTL).Unix() {
		t.Fatal("verify", err)
	}
	for i, alter := range []func(*edge.Request){
		func(q *edge.Request) { q.Owner.UserID = "v" }, func(q *edge.Request) { q.Owner.TenantID = "t2" }, func(q *edge.Request) { q.AgentID = "other" },
		func(q *edge.Request) { q.AgentVersion++ }, func(q *edge.Request) { q.DeviceID = "d2" }, func(q *edge.Request) { q.MountID = "m2" },
		func(q *edge.Request) { q.Path = "README.md" }, func(q *edge.Request) { q.Operation = edge.List }, func(q *edge.Request) { q.RunID = "r2" },
		func(q *edge.Request) { q.LeaseEpoch++ }, func(q *edge.Request) { q.SessionID = "s2" }, func(q *edge.Request) { q.ToolCallID = "another" },
		func(q *edge.Request) {
			parts := strings.Split(q.Passport, ".")
			parts[1] += "A"
			q.Passport = strings.Join(parts, ".")
		},
	} {
		changed := r
		alter(&changed)
		if _, err := verifier.VerifyEdgePassport(changed); !errors.Is(err, api.ErrForbidden) {
			t.Errorf("tampered field %d accepted: %v", i, err)
		}
	}
	ls := r
	ls.Operation = edge.List
	leased.Scopes = []string{"edge:workspace:*"}
	if _, err := issuer.MintEdgePassport(t.Context(), leased, ls, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("mutable parent grant broadened", err)
	}
	now = now.Add(EdgePassportTTL)
	if _, err := verifier.VerifyEdgePassport(r); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("expired accepted", err)
	}
	now = time.Unix(leased.ExpiresAt-2, 0)
	r.Passport, err = issuer.MintEdgePassport(t.Context(), leased, r, check)
	if err != nil {
		t.Fatal(err)
	}
	c, err = verifier.VerifyEdgePassport(r)
	if err != nil || c.ExpiresAt != leased.ExpiresAt {
		t.Fatal("child outlived parent", err)
	}
}

func TestEdgePassportRequiresDurableApprovalAndBindsExactOperation(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	r := edge.Request{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, DeviceID: "device", MountID: "mount", SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 1, LeaseEpoch: 3, ToolCallID: "call", Operation: edge.Exec, Argv: []string{"program", "one", "two"}, Cwd: "src", TimeoutSeconds: 300, ApprovalID: "decision"}
	parent, err := AgentRootGrant(r.Owner, "dot", r.SessionID, r.AgentID, r.AgentVersion, []string{edge.ScopeFor(edge.Exec), edge.ScopeFor(edge.Write), edge.ScopeFor(edge.Preview)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := func(context.Context, api.Scope, Actor) error { return nil }
	spec := DelegationSpec{DotID: "dot", AgentID: r.AgentID, AgentVersion: r.AgentVersion, SessionID: r.SessionID, RunID: r.RunID, LeaseEpoch: r.LeaseEpoch, Scopes: parent.Scopes}
	issuer := keys[Runtime]
	_, leased, err := issuer.MintAgentPassport(t.Context(), parent, spec, check)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := keys[Gateway].EdgeVerifier()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = issuer.MintEdgePassport(t.Context(), leased, r, check); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("approval id alone permitted signing", err)
	}
	denied := func(context.Context, edge.Request) error { return api.ErrConflict }
	if _, err = issuer.MintEdgePassport(t.Context(), leased, r, check, denied); !errors.Is(err, api.ErrConflict) {
		t.Fatal("unapproved request", err)
	}
	approved := func(_ context.Context, q edge.Request) error {
		if q.ApprovalID != r.ApprovalID || q.ArgumentsDigest() != r.ArgumentsDigest() {
			return api.ErrForbidden
		}
		return nil
	}
	r.Passport, err = issuer.MintEdgePassport(t.Context(), leased, r, check, approved)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := verifier.VerifyEdgePassport(r)
	if err != nil || claims.EdgeApprovalID != r.ApprovalID || claims.EdgeArguments != r.ArgumentsDigest() || claims.ExpiresAt != leased.ExpiresAt {
		t.Fatal("approved command", err)
	}
	for _, edit := range []func(*edge.Request){
		func(q *edge.Request) { q.Argv = []string{"program", "one two"} },
		func(q *edge.Request) { q.Argv = []string{"another", "one", "two"} },
		func(q *edge.Request) { q.Cwd = "other" },
		func(q *edge.Request) { q.TimeoutSeconds-- },
		func(q *edge.Request) { q.ApprovalID = "different" },
		func(q *edge.Request) { q.LeaseEpoch++ },
		func(q *edge.Request) { q.MountID = "different" },
	} {
		q := r
		edit(&q)
		if _, err = verifier.VerifyEdgePassport(q); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("changed command accepted", err)
		}
	}
	r.Argv, r.Cwd, r.TimeoutSeconds, r.ApprovalID = nil, "", 0, ""
	r.Operation, r.Path, r.Content = edge.Write, "dir/file", []byte("permitted")
	r.Passport, err = issuer.MintEdgePassport(t.Context(), leased, r, check)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = verifier.VerifyEdgePassport(r); err != nil {
		t.Fatal(err)
	}
	r.Content = []byte("changed")
	if _, err = verifier.VerifyEdgePassport(r); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("changed write accepted", err)
	}
	r.Operation, r.Path, r.Content, r.Port = edge.Preview, "", nil, 3000
	r.Passport, err = issuer.MintEdgePassport(t.Context(), leased, r, check)
	if err != nil {
		t.Fatal(err)
	}
	r.Port = 5173
	if _, err = verifier.VerifyEdgePassport(r); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("changed port accepted", err)
	}
}

func TestEdgePreviewStreamPinsDeviceAudienceSignerExpiryAndScope(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	keys, err := NewDevelopmentAuthoritiesWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	q := edge.PreviewStream{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, DeviceID: "device", MountID: "mount", Generation: "first", BindingRevision: 2,
		SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 2, Port: 3000}
	until := now.Add(35 * time.Second)
	q.Passport, err = keys[Gateway].MintEdgePreview(q, until)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := keys[Gateway].EdgePairingJWKS()
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewEdgeVerifierWithClock(pins, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	c, err := v.VerifyEdgePreview(q)
	if err != nil || !v.CanVerifyPreview() || c.ExpiresAt != until.Unix() {
		t.Fatal("preview expiry", err)
	}
	for _, edit := range []func(*edge.PreviewStream){
		func(p *edge.PreviewStream) { p.Generation = "second" },
		func(p *edge.PreviewStream) { p.BindingRevision++ },
		func(p *edge.PreviewStream) { p.Owner.UserID = "other" },
		func(p *edge.PreviewStream) { p.MountID = "other" },
		func(p *edge.PreviewStream) { p.SessionID = "other" },
		func(p *edge.PreviewStream) { p.RunID = "other" },
		func(p *edge.PreviewStream) { p.DeviceID = "other" },
		func(p *edge.PreviewStream) { p.AgentVersion++ },
		func(p *edge.PreviewStream) { p.Port++ },
	} {
		p := q
		edit(&p)
		if _, err = v.VerifyEdgePreview(p); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("tampered preview", err)
		}
	}
	if _, err = keys[Runtime].MintEdgePreview(q, until); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("runtime preview signer", err)
	}
	legacyPins, err := keys[Gateway].EdgePublicJWKS()
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := NewEdgeVerifierWithClock(legacyPins, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = legacy.VerifyEdgePreview(q); legacy.CanVerifyPreview() || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unpaired gateway key", err)
	}
	grant := PreviewGrant{Owner: q.Owner, DeviceID: q.DeviceID, MountID: q.MountID, Generation: q.Generation, BindingRevision: q.BindingRevision,
		SessionID: q.SessionID, RunID: q.RunID, AgentID: q.AgentID, AgentVersion: q.AgentVersion, Port: q.Port}
	ticket, _, err := keys[Gateway].MintPreview(grant, "https://preview.test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = keys[Gateway].VerifyPreview(ticket, "https://preview.test"); err != nil {
		t.Fatal(err)
	}
	if _, err = keys[Gateway].VerifyPreview(q.Passport, "https://preview.test"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("device token accepted by public preview", err)
	}
	p := q
	p.Passport = ticket
	if _, err = v.VerifyEdgePreview(p); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("public preview accepted by device", err)
	}
	grant.SandboxID = "cloud-sandbox"
	if _, _, err = keys[Gateway].MintPreview(grant, "https://preview.test"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("dual destinations", err)
	}
	now = until
	if _, err = v.VerifyEdgePreview(q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("expired device grant", err)
	}
}
