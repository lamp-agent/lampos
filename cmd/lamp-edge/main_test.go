package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

func TestLoginPinAndMountChallenge(t *testing.T) {
	runtimeKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	gatewayKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwks, _ := json.Marshal(map[string]any{"keys": []any{
		map[string]string{"kid": "r1", "iss": "spiffe://lamp/svc/runtime", "kty": "OKP", "crv": "Ed25519", "x": base64.RawURLEncoding.EncodeToString(runtimeKey)},
		map[string]string{"kid": "g1", "iss": "spiffe://lamp/svc/gateway", "kty": "OKP", "crv": "Ed25519", "x": base64.RawURLEncoding.EncodeToString(gatewayKey)},
	}})
	nextKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nextJWKS := bytes.ReplaceAll(jwks, []byte(base64.RawURLEncoding.EncodeToString(runtimeKey)), []byte(base64.RawURLEncoding.EncodeToString(nextKey)))
	parent := t.TempDir()
	dir := filepath.Join(parent, "credentials")
	work := filepath.Join(parent, "workspace")
	if err = os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	code := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	nonce := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	var mu sync.Mutex
	var deviceKey ed25519.PublicKey
	var firstPollSignature []byte
	var generation int
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+edgePrefix+"/pair/start", func(w http.ResponseWriter, r *http.Request) {
		var in edge.PairStart
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.PublicKey) != ed25519.PublicKeySize {
			t.Error("invalid public key")
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		deviceKey = in.PublicKey
		generation++
		mu.Unlock()
		json.NewEncoder(w).Encode(edge.PairTicket{PairID: code, UserCode: "ABCD-EFGH-2345", ExpiresAt: time.Now().Add(time.Minute), IntervalSeconds: 1})
	})
	mux.HandleFunc("POST "+edgePrefix+"/pair/poll", func(w http.ResponseWriter, r *http.Request) {
		var poll edge.PairPoll
		mu.Lock()
		pub := deviceKey
		mu.Unlock()
		if json.NewDecoder(r.Body).Decode(&poll) != nil || poll.PairID != code || !ed25519.Verify(pub, edge.PairProofMessage(code), poll.Signature) {
			t.Error("invalid device polling proof")
			w.WriteHeader(403)
			return
		}
		mu.Lock()
		lost := firstPollSignature == nil
		secondPair := generation == 2
		if !lost && !secondPair && !bytes.Equal(firstPollSignature, poll.Signature) {
			t.Error("poll retry changed the signed claim")
		}
		if lost {
			firstPollSignature = append([]byte(nil), poll.Signature...)
		}
		mu.Unlock()
		if lost {
			// Simulate an approved response lost on the wire after the server committed.
			w.Header().Set("Content-Length", "100")
			w.Write([]byte("{"))
			return
		}
		keys := jwks
		if secondPair {
			keys = nextJWKS
		}
		json.NewEncoder(w).Encode(edge.PairResult{Status: edge.Approved, DeviceID: "device-7", TenantID: "org", UserID: "owner", ServerJWKS: keys})
	})
	mux.HandleFunc("POST "+edgePrefix+"/challenge", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"nonce": nonce, "expires_at": time.Now().Add(time.Minute)})
	})
	checked := make(chan edge.MountSpec, 1)
	mux.HandleFunc("GET "+edgePrefix+"/connect", func(w http.ResponseWriter, r *http.Request) {
		if err := logout(dir, io.Discard); !errors.Is(err, errProfileBusy) {
			t.Errorf("logout while up was running: %v", err)
		}
		mounts := r.Header.Get("X-Lamp-Edge-Mounts")
		raw, err := base64.RawURLEncoding.DecodeString(mounts)
		var m []edge.MountSpec
		sig, _ := base64.RawURLEncoding.DecodeString(r.Header.Get("X-Lamp-Edge-Signature"))
		mu.Lock()
		pub := deviceKey
		mu.Unlock()
		valid := err == nil && json.Unmarshal(raw, &m) == nil && len(m) == 1 && m[0].Alias == "repo" && m[0].RootPathDisplay == "repo" && m[0].ValidateCapabilities() == nil &&
			r.Header.Get("X-Lamp-Edge-Device") == "device-7" && r.Header.Get("X-Lamp-Edge-Nonce") == nonce &&
			ed25519.Verify(pub, []byte("lamp-edge-connect-v1\ndevice-7\n"+nonce+"\n"+mounts), sig)
		if valid {
			checked <- m[0]
		} else {
			checked <- edge.MountSpec{}
		}
		w.WriteHeader(http.StatusForbidden)
	})
	server := httptest.NewTLSServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var output bytes.Buffer
	if err = login(ctx, dir, server.URL, "test laptop", false, server.Client(), &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "ABCD-EFGH-2345") || strings.Contains(output.String(), code) {
		t.Fatal("unexpected pairing instructions")
	}
	var p pairing
	if err = readPrivate(dir, credentialFile, &p); err != nil || !bytes.Equal(p.ServerJWKS, jwks) || !p.valid() {
		t.Fatal("bad pinned state", err)
	}
	originalSeed := append([]byte(nil), p.Seed...)
	if err = login(ctx, dir, server.URL, "again", false, server.Client(), io.Discard); err == nil {
		t.Fatal("overwrote existing key")
	}
	if err = readPrivate(dir, credentialFile, &p); err != nil || !bytes.Equal(originalSeed, p.Seed) {
		t.Fatal("device credential replaced")
	}
	if err = up(ctx, dir, work, "repo", "READ_ONLY", edge.Capabilities{Read: true}, false, server.Client(), io.Discard); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked connection should stop: %v", err)
	}
	select {
	case registered := <-checked:
		if registered.ExecPolicy != edge.ReadOnly || !registered.Capabilities.Read || registered.Capabilities.Exec || registered.Capabilities.Write || len(registered.Capabilities.PreviewPorts) != 0 {
			t.Fatal("invalid connection signature or mount disclosure")
		}
	default:
		t.Fatal("missing handshake")
	}
	caps, err := mountCapabilities(true, true, "5173,3000")
	if err != nil {
		t.Fatal(err)
	}
	if err = up(ctx, dir, work, "repo", "", caps, false, server.Client(), io.Discard); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("device opt-in handshake: %v", err)
	}
	registered := <-checked
	if registered.ExecPolicy != edge.LocalOptIn || !registered.Capabilities.Write || !registered.Capabilities.Exec || !slices.Equal(registered.Capabilities.PreviewPorts, []int{3000, 5173}) {
		t.Fatalf("signed opt-in registration: %+v", registered)
	}
	root, err := resolveRoot(dir, work)
	if err != nil {
		t.Fatal(err)
	}
	if err = bindPath(dir, p.DeviceID, "repo", root); err != nil {
		t.Fatal(err)
	}
	if err = bindPath(dir, p.DeviceID, "repo", dir); err == nil {
		t.Fatal("rebound alias")
	}
	if _, err = resolveRoot(dir, parent); err == nil {
		t.Fatal("credential ancestor mounted")
	}
	if _, err = resolveRoot(dir, dir); err == nil {
		t.Fatal("credential directory mounted")
	}
	sentinel := filepath.Join(dir, "unrelated")
	if err = os.WriteFile(sentinel, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = logout(dir, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err = logout(dir, io.Discard); err != nil {
		t.Fatal("second logout", err)
	}
	if _, err = os.Lstat(filepath.Join(dir, credentialFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("credential after logout: %v", err)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "preserve" {
		t.Fatal("unexpected change to unrelated file")
	}
	if err = login(ctx, dir, server.URL, "paired again", false, server.Client(), io.Discard); err != nil {
		t.Fatal("re-pair", err)
	}
	if err = readPrivate(dir, credentialFile, &p); err != nil || bytes.Equal(p.Seed, originalSeed) || !bytes.Equal(p.ServerJWKS, nextJWKS) {
		t.Fatal("expected fresh device key and newly pinned runtime signing keys", err)
	}
}
func TestOriginAndPolicy(t *testing.T) {
	for _, raw := range []string{"http://127.0.0.1", "http://domain.example", "https://u:p@example.com", "https://example.com/other", "https://example.com?", "https://example.com#", "https://example.com/%2F"} {
		if got, err := gatewayOrigin(raw, false); err == nil {
			t.Fatalf("unexpected permitted origin %s", got)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:8090", "http://localhost", "http://[::1]", "https://gateway.example.org"} {
		if _, err := gatewayOrigin(raw, true); err != nil {
			t.Error(err)
		}
	}
	if _, err := gatewayOrigin("http://localhost.example.org", true); err == nil {
		t.Fatal("accepted lookalike loopback origin")
	}
	if err := up(t.Context(), t.TempDir(), ".", "repo", "FULL_AUTO", edge.Capabilities{Read: true}, false, httpClient(), io.Discard); err == nil {
		t.Fatal("accepted unknown execution policy")
	}
}

func TestReadPrivateIdentitySurvivesRename(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "profile")
	if err := prepareDirectory(dir); err != nil {
		t.Fatal(err)
	}
	if err := savePrivate(dir, credentialFile, "original"); err != nil {
		t.Fatal(err)
	}
	var got string
	protected, err := readPrivateIdentity(dir, credentialFile, &got)
	if err != nil || got != "original" {
		t.Fatal("did not read original handle", err)
	}
	moved := filepath.Join(dir, "moved")
	if err = os.Rename(filepath.Join(dir, credentialFile), moved); err != nil {
		t.Fatal(err)
	}
	if err = savePrivate(dir, credentialFile, "replacement"); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(moved)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	movedInfo, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := readPrivateIdentity(dir, credentialFile, &got)
	if err != nil || !os.SameFile(protected, movedInfo) || os.SameFile(protected, replacement) {
		t.Fatal("protected identity followed the old path", err)
	}
}
