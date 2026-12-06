package identity

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v3"
)

func TestOIDCIDTokenVerification(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edPublic, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		alg     jose.SignatureAlgorithm
		private any
		public  any
	}{
		{jose.RS256, rsaKey, &rsaKey.PublicKey},
		{jose.ES256, ecKey, &ecKey.PublicKey},
		{jose.EdDSA, edKey, edPublic},
	} {
		t.Run(string(tc.alg), func(t *testing.T) {
			p, issuer, keyID, hits := mockOIDCKeys(t, tc.public, tc.alg)
			target := issuer + "/keys"
			sign := func(options func(map[string]any)) string {
				claims := map[string]any{
					"iss": issuer, "aud": []string{"client"}, "sub": "immutable-subject",
					"exp": time.Now().Add(time.Minute).Unix(), "iat": time.Now().Unix(), "nonce": "browser-nonce",
					"email": "member@example.test", "email_verified": true,
				}
				options(claims)
				return oidcTestToken(t, tc.alg, tc.private, keyID.Load().(string), claims)
			}
			valid, err := p.verify(t.Context(), target, sign(func(map[string]any) {}), "browser-nonce")
			if err != nil || valid != (OIDCIdentity{Issuer: issuer, Subject: "immutable-subject", Email: "member@example.test"}) {
				t.Fatalf("valid ID token rejected: %+v %v", valid, err)
			}
			for name, mutate := range map[string]func(map[string]any){
				"issuer":    func(q map[string]any) { q["iss"] = issuer + "/wrong" },
				"audience":  func(q map[string]any) { q["aud"] = "another-client" },
				"party":     func(q map[string]any) { q["aud"] = []string{"client", "other"} },
				"expiry":    func(q map[string]any) { q["exp"] = time.Now().Add(-time.Second).Unix() },
				"notBefore": func(q map[string]any) { q["nbf"] = time.Now().Add(time.Minute).Unix() },
				"nonce":     func(q map[string]any) { q["nonce"] = "wrong-nonce" },
				"subject":   func(q map[string]any) { delete(q, "sub") },
			} {
				t.Run(name, func(t *testing.T) {
					if _, err := p.verify(t.Context(), target, sign(mutate), "browser-nonce"); !errors.Is(err, ErrOIDCCredential) {
						t.Fatalf("invalid claim accepted: %v", err)
					}
				})
			}
			if cachedFetches := hits.Load(); cachedFetches != 1 {
				t.Fatalf("cached JWKS fetched %d times", cachedFetches)
			}
			keyID.Store("rotated")
			if _, err := p.verify(t.Context(), target, sign(func(map[string]any) {}), "browser-nonce"); err != nil || hits.Load() != 2 {
				t.Fatalf("rotated JWKS key rejected: %v, %d fetches", err, hits.Load())
			}
			parts := strings.Split(sign(func(map[string]any) {}), ".")
			signature, err := base64.RawURLEncoding.DecodeString(parts[2])
			if err != nil {
				t.Fatal(err)
			}
			signature[0] ^= 1
			parts[2] = base64.RawURLEncoding.EncodeToString(signature)
			if _, err := p.verify(t.Context(), target, strings.Join(parts, "."), "browser-nonce"); !errors.Is(err, ErrOIDCCredential) {
				t.Fatalf("bad signature accepted: %v", err)
			}
		})
	}
}

func TestOIDCPKCETokenExchange(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var issuer string
	var challenge string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(oidcMetadata{Issuer: issuer, Authorize: issuer + "/authorize", Token: issuer + "/token", JWKS: issuer + "/keys"})
		case "/keys":
			_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: pub, KeyID: "id", Algorithm: "EdDSA"}}})
		case "/token":
			if err := r.ParseForm(); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			clientID, secret, basic := r.BasicAuth()
			verifierDigest := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			if r.Method != http.MethodPost || !basic || clientID != "client" || secret != "test-secret" ||
				r.Form.Get("code") != "idp-code" || r.Form.Get("grant_type") != "authorization_code" ||
				r.Form.Get("redirect_uri") != issuer+"/callback" || challenge != base64.RawURLEncoding.EncodeToString(verifierDigest[:]) {
				t.Error("token request failed client authentication or PKCE")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			claims := map[string]any{"iss": issuer, "aud": "client", "sub": "subject", "nonce": "nonce", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix()}
			_ = json.NewEncoder(w).Encode(map[string]string{"id_token": oidcTestToken(t, jose.EdDSA, priv, "id", claims)})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	issuer = server.URL
	p, err := NewOIDCProvider(OIDCProviderOptions{Issuer: issuer, ClientID: "client", ClientSecret: "test-secret", RedirectURL: issuer + "/callback"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	verifier, pkce, err := NewPKCE()
	if err != nil {
		t.Fatal(err)
	}
	challenge = pkce
	u, err := p.AuthorizeURL(t.Context(), "state", "nonce", challenge)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(u)
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Query()
	if q.Get("state") != "state" || q.Get("nonce") != "nonce" || q.Get("code_challenge_method") != "S256" ||
		q.Get("code_challenge") != challenge || q.Get("scope") != "openid" || q.Has("code_verifier") {
		t.Fatal("invalid authorization request")
	}
	if result, err := p.Exchange(t.Context(), "idp-code", verifier, "nonce"); err != nil || result.Subject != "subject" {
		t.Fatalf("exchange failed: %v", err)
	}
}

func mockOIDCKeys(t *testing.T, public any, alg jose.SignatureAlgorithm) (*OIDCProvider, string, *atomic.Value, *atomic.Int64) {
	t.Helper()
	var keyID atomic.Value
	keyID.Store("original")
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: public, KeyID: keyID.Load().(string), Algorithm: string(alg)}}})
	}))
	t.Cleanup(server.Close)
	issuer := server.URL
	p, err := NewOIDCProvider(OIDCProviderOptions{Issuer: issuer, ClientID: "client", ClientSecret: "secret", RedirectURL: issuer + "/callback"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return p, issuer, &keyID, &hits
}

func oidcTestToken(t *testing.T, alg jose.SignatureAlgorithm, private any, kid string, claims map[string]any) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: private}, new(jose.SignerOptions).WithHeader(jose.HeaderKey("kid"), kid))
	if err != nil {
		t.Error(err)
		return ""
	}
	raw, err := json.Marshal(claims)
	if err != nil {
		t.Error(err)
		return ""
	}
	signed, err := signer.Sign(raw)
	if err != nil {
		t.Error(err)
		return ""
	}
	compact, err := signed.CompactSerialize()
	if err != nil {
		t.Error(err)
	}
	return compact
}
