package identity

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

type rotationKey struct {
	pub     jwk
	private ed25519.PrivateKey
}

func testKey(t *testing.T, role, kid string) rotationKey {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return rotationKey{jwk{Kid: kid, Kty: "OKP", Crv: "Ed25519", Iss: service(role), X: b64.EncodeToString(pub)}, priv}
}

func rotationJWKS(t *testing.T, keys ...rotationKey) []byte {
	t.Helper()
	var pub []jwk
	for _, k := range keys {
		pub = append(pub, k.pub)
	}
	raw, err := json.Marshal(map[string]any{"keys": pub})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (k rotationKey) signer(t *testing.T) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]string{"kid": k.pub.Kid, "seed": b64.EncodeToString(k.private.Seed())})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertKid(t *testing.T, raw, kid string) {
	t.Helper()
	part, _, _ := strings.Cut(raw, ".")
	data, err := b64.DecodeString(part)
	var head header
	if err != nil || json.Unmarshal(data, &head) != nil || head.Kid != kid {
		t.Fatal("wrong active signer")
	}
}

func TestProjectedKeyRotationOnLiveReplicas(t *testing.T) {
	v0, v1, v2 := testKey(t, Runtime, "key_v0"), testKey(t, Runtime, "key_v1"), testKey(t, Runtime, "key_v2")
	hands := testKey(t, Computerd, Computerd)
	dir := t.TempDir()
	public, private := filepath.Join(dir, "jwks.json"), filepath.Join(dir, "signer.json")
	replace := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path+".tmp", data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	}
	replace(public, rotationJWKS(t, hands, v0, v1))
	replace(private, v0.signer(t))
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", public)
	t.Setenv("LAMP_RUNTIME_SIGNING_KEY_FILE", private)
	t.Setenv("LAMP_RUNTIME_ED25519_SEED", "")
	t.Setenv("LAMP_RUNTIME_KEY_ID", "")
	t.Setenv("LAMP_COMPUTERD_SIGNING_KEY_FILE", "")
	t.Setenv("LAMP_COMPUTERD_ED25519_SEED", b64.EncodeToString(hands.private.Seed()))
	t.Setenv("LAMP_COMPUTERD_KEY_ID", "")
	a, err := LoadAuthority(Runtime)
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadAuthority(Computerd)
	if err != nil {
		t.Fatal(err)
	}
	v, err := LoadWorkloadVerifier(Computerd)
	if err != nil {
		t.Fatal(err)
	}
	// Keep token age independent of host wall-clock corrections while
	// exercising the actual projected-file poll interval and stale-key cutoff.
	anchor := time.Now()
	clock := func() time.Time { return anchor.Add(time.Since(anchor)) }
	a.now, b.now, v.authority.now = clock, clock, clock
	if len(v.authority.keys.current.Load().private) != 0 {
		t.Fatal("public verifier retained a signer")
	}
	edgeVerifier, err := b.EdgeVerifier()
	if err != nil {
		t.Fatal(err)
	}
	root, err := AgentRootGrant(owner, "dot", "primary", api.DefaultAgentID, 1, []string{"computer:personal:*", edge.ScopeFor(edge.Read)}, 2)
	if err != nil {
		t.Fatal(err)
	}
	spec := DelegationSpec{AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "run", LeaseEpoch: 4, Scopes: []string{"computer:personal:status", edge.ScopeFor(edge.Read)}}
	type pair struct {
		passport, workload string
		request            edge.Request
	}
	issue := func(kid string) pair {
		t.Helper()
		check := func(context.Context, api.Scope, Actor) error { return nil }
		p, leased, err := a.MintAgentPassport(t.Context(), root, spec, check)
		if err != nil {
			t.Fatal(err)
		}
		w, err := a.MintWorkload(Computerd)
		if err != nil {
			t.Fatal(err)
		}
		assertKid(t, p, kid)
		assertKid(t, w, kid)
		r := edge.Request{Owner: owner, DeviceID: "device", MountID: "mount", AgentID: spec.AgentID, AgentVersion: spec.AgentVersion, SessionID: spec.SessionID, RunID: spec.RunID, LeaseEpoch: spec.LeaseEpoch, ToolCallID: "call-1", Operation: edge.Read, Path: "example.txt"}
		r.Passport, err = a.MintEdgePassport(t.Context(), leased, r, check)
		if err != nil {
			t.Fatal(err)
		}
		return pair{p, w, r}
	}
	verify := func(tokens pair, want bool) {
		t.Helper()
		_, p := b.VerifyPassport(tokens.passport, owner, "primary", "computer:personal:status")
		_, w := v.VerifyWorkload(tokens.workload, Runtime)
		_, e := edgeVerifier.VerifyEdgePassport(tokens.request)
		if (p == nil) != want || (w == nil) != want || (e == nil) != want {
			t.Fatalf("want accepted=%v, passport=%v workload=%v shared=%v", want, p, w, e)
		}
	}
	old := issue("key_v0")
	replace(private, v1.signer(t))
	if err := a.ReloadFromFiles(); err != nil {
		t.Fatal(err)
	}
	live := issue("key_v1")
	verify(old, true)
	verify(live, true)
	// A partially projected pair must never publish a mismatched kid and signer.
	replace(private, v2.signer(t))
	if err := a.ReloadFromFiles(); err == nil {
		t.Fatal("accepted an unpinned signer")
	}
	verify(issue("key_v1"), true)
	replace(public, rotationJWKS(t, hands, v1, v2))
	// Wait for the real on-use refresh, with no calls to ReloadFromFiles.
	time.Sleep(keyPollInterval + 10*time.Millisecond)
	next := issue("key_v2")
	verify(old, false)
	verify(live, true)
	verify(next, true)
	replace(public, rotationJWKS(t, hands, v2))
	if err := v.ReloadFromFiles(); err != nil {
		t.Fatal(err)
	}
	if err := b.ReloadFromFiles(); err != nil {
		t.Fatal(err)
	}
	verify(live, false)
	verify(next, true)
	replace(public, []byte("{"))
	if err := b.ReloadFromFiles(); err == nil {
		t.Fatal("accepted incomplete key file")
	}
	verify(next, true)
	stale := *b.keys.current.Load()
	stale.good = time.Now().Add(-maxKeyStaleness - time.Second)
	b.keys.current.Store(&stale)
	if _, err := b.VerifyWorkload(next.workload, Runtime); !errors.Is(err, errKeysUnavailable) {
		t.Fatal("trusted stale key after grace period", err)
	}
	replace(public, rotationJWKS(t, hands, v2))
	if err := b.ReloadFromFiles(); err != nil {
		t.Fatal(err)
	}
	verify(next, true)
}

func TestRotationObserverOnlySeesCommittedChanges(t *testing.T) {
	a, b := testKey(t, Runtime, "key-a"), testKey(t, Runtime, "key-b")
	jwks := rotationJWKS(t, a, b)
	issuer, err := NewAuthority(Runtime, "key-a", a.private, jwks)
	if err != nil {
		t.Fatal(err)
	}
	var changes int
	SetKeyRotationObserver(func(old, next string) {
		if old == next || strings.Contains(old, b64.EncodeToString(a.private)) || strings.Contains(next, b64.EncodeToString(b.private)) {
			t.Fatal("invalid rotation metadata")
		}
		changes++
	})
	defer SetKeyRotationObserver(nil)
	if err := issuer.Reload("key-a", a.private, jwks); err != nil {
		t.Fatal(err)
	}
	if changes != 0 {
		t.Fatal("no-op reload audited as rotation")
	}
	invalid := testKey(t, Runtime, "key-a")
	if err := issuer.Reload("key-a", invalid.private, rotationJWKS(t, invalid)); err == nil || changes != 0 {
		t.Fatal("rejected update produced a rotation")
	}
	if err := issuer.Reload("key-b", b.private, jwks); err != nil || changes != 1 {
		t.Fatal("missing signer rotation", err)
	}
	if err := issuer.Reload("key-b", b.private, rotationJWKS(t, b)); err != nil || changes != 2 {
		t.Fatal("missing trust retirement", err)
	}
}

func TestConcurrentReloadHasOneSigningGeneration(t *testing.T) {
	keys := []rotationKey{testKey(t, Runtime, "one"), testKey(t, Runtime, "two")}
	jwks := rotationJWKS(t, keys...)
	issuer, err := NewAuthority(Runtime, "one", keys[0].private, jwks)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewWorkloadVerifier(Gateway, jwks)
	if err != nil {
		t.Fatal(err)
	}
	// This race checks atomic key publication. Keep issuance and verification
	// in one validity window even if the host resynchronizes its wall clock.
	clock := func() time.Time { return time.Unix(1800000000, 0) }
	issuer.now, verifier.authority.now = clock, clock
	if err := verifier.Reload(rotationJWKS(t, testKey(t, Gateway, "two"))); err == nil {
		t.Fatal("rebound an existing kid")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				raw, err := issuer.MintWorkload(Gateway)
				if err != nil {
					t.Error(err)
					return
				}
				if _, err = verifier.VerifyWorkload(raw, Runtime); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := range 60 {
		k := keys[i%2]
		if err := issuer.Reload(k.pub.Kid, k.private, jwks); err != nil {
			t.Fatal(err)
		}
		if err := verifier.Reload(jwks); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

func TestErasureReceiptPurposeAndArchivedPublicKeys(t *testing.T) {
	old, next := testKey(t, Scheduler, "scheduler-old"), testKey(t, Scheduler, "scheduler-new")
	runtime := testKey(t, Runtime, "runtime")
	pins := rotationJWKS(t, old, next, runtime)
	issuer, err := NewAuthority(Scheduler, old.pub.Kid, old.private, pins)
	if err != nil {
		t.Fatal(err)
	}
	audit, err := NewWorkloadVerifier(App, pins)
	if err != nil {
		t.Fatal(err)
	}
	const job = "2c78cac9-d716-445c-919c-fd932cbc318b"
	completed := time.Unix(1700000000, 123456789)
	raw, err := issuer.SignErasureReceipt(job, completed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := issuer.SignErasureReceipt("alice@example.invalid", completed); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted personal data as job identifier")
	}
	assertKid(t, raw, old.pub.Kid)
	if err := issuer.Reload(next.pub.Kid, next.private, pins); err != nil {
		t.Fatal(err)
	}
	got, err := issuer.VerifyErasureReceipt(raw)
	if err != nil || got.JobID != job || got.Version != 1 || got.CompletedAt != completed.UTC().Truncate(time.Second) {
		t.Fatal("missing receipt or wrong fields", err)
	}
	if _, err := audit.VerifyWorkload(raw, Scheduler); err == nil {
		t.Fatal("receipt accepted as RPC credential")
	}
	w, err := issuer.MintWorkload(App)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audit.VerifyErasureReceipt(w); err == nil {
		t.Fatal("workload accepted as receipt")
	}
	other, err := NewAuthority(Runtime, runtime.pub.Kid, runtime.private, pins)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.SignErasureReceipt(job, completed); err == nil {
		t.Fatal("runtime signed scheduler receipt")
	}
	forged, err := other.signPayload(erasureReceiptType, got)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audit.VerifyErasureReceipt(forged); err == nil {
		t.Fatal("trusted non-scheduler receipt")
	}
	if err := issuer.Reload(next.pub.Kid, next.private, rotationJWKS(t, next)); err != nil {
		t.Fatal(err)
	}
	if _, err := issuer.VerifyErasureReceipt(raw); err == nil {
		t.Fatal("verified removed scheduler pin")
	}
	if _, err := audit.VerifyErasureReceipt(raw); err != nil {
		t.Fatal("archived public key verification", err)
	}
	parts := strings.Split(raw, ".")
	parts[1] = b64.EncodeToString([]byte("{}"))
	if _, err := audit.VerifyErasureReceipt(strings.Join(parts, ".")); err == nil {
		t.Fatal("verified tampered receipt")
	}
}
