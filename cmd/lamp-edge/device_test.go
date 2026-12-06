package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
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
	"github.com/lamp-agent/lampos/computer/edge/workspace"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestDevicePreviewPortFlags(t *testing.T) {
	for _, raw := range []string{"-1", "3000,,4000", "+3000", "0", "80", "17382", "65536", "3000,3000", "3000-3002", "127.0.0.1:3000", "03000"} {
		if _, err := mountCapabilities(false, false, raw); err == nil {
			t.Errorf("accepted port list %q", raw)
		}
	}
	got, err := mountCapabilities(false, false, "8080, 3000,5173")
	if err != nil || !got.Read || got.Exec || got.Write || !slices.Equal(got.PreviewPorts, []int{3000, 5173, 8080}) {
		t.Fatal(got, err)
	}
}

func TestOnlyOneClaimOfAnApprovedDeviceCall(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "profile")
	if err := prepareDirectory(dir); err != nil {
		t.Fatal(err)
	}
	const attempts = 12
	errs := make(chan error, attempts)
	var group sync.WaitGroup
	for i := range attempts {
		group.Add(1)
		go func() {
			defer group.Done()
			// Reconnection can produce a new token and takeover can advance the
			// epoch. Neither creates a second approved tool invocation.
			q := edge.Request{Owner: api.Scope{TenantID: "t", UserID: "u"}, DeviceID: "d", MountID: "m", SessionID: "s", RunID: "r", ToolCallID: "call", Operation: edge.Exec, Argv: []string{"whoami"}, Cwd: ".", LeaseEpoch: uint64(i + 1), ApprovalID: "approval"}
			errs <- reserveCommand(dir, q)
		}()
	}
	group.Wait()
	close(errs)
	won := 0
	for err := range errs {
		if err == nil {
			won++
		} else if !errors.Is(err, api.ErrConflict) {
			t.Fatal(err)
		}
	}
	if won != 1 {
		t.Fatalf("%d device calls claimed the same approval", won)
	}
}

// Invoked by the approved-command test as an ordinary argv-based program.
func TestEdgeDeviceCommandHelper(t *testing.T) {
	if os.Args[len(os.Args)-1] == "approved-command-test" {
		if err := os.WriteFile("approved.txt", []byte("ok"), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDeviceCapabilityDispatchAndEditRestore(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := keys[identity.Gateway].EdgePairingJWKS()
	if err != nil {
		t.Fatal(err)
	}
	v, err := identity.NewEdgeVerifier(jwks)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "org", UserID: "owner"}
	device, alias, sid := "device-1", "repo", "session-1"
	mount := edge.MountID(device, alias)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/preview-check":
			_, _ = io.WriteString(w, "workspace preview")
		case edgePrefix + "/challenge":
			nonce := make([]byte, 32)
			_, _ = rand.Read(nonce)
			_ = json.NewEncoder(w).Encode(edge.Challenge{Nonce: base64.RawURLEncoding.EncodeToString(nonce), ExpiresAt: time.Now().Add(30 * time.Second)})
		case edgePrefix + "/local-snapshots":
			var p edge.SnapshotProof
			if json.NewDecoder(r.Body).Decode(&p) != nil || !p.Verify(pub, time.Now()) || p.Statement.Action != edge.SnapshotHead || p.Statement.Owner != owner || p.Statement.SessionID != sid || p.Statement.MountID != mount {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(edge.SnapshotReply{ValidUntil: p.Statement.ExpiresAt})
		default:
			http.NotFound(w, r)
		}
	}))
	defer web.Close()
	root := t.TempDir()
	profile := filepath.Join(t.TempDir(), "profile")
	if err := prepareDirectory(profile); err != nil {
		t.Fatal(err)
	}
	p := pairing{Gateway: web.URL, DeviceID: device, TenantID: owner.TenantID, UserID: owner.UserID, Seed: priv.Seed(), ServerJWKS: jwks}
	if err = savePrivate(profile, credentialFile, p); err != nil {
		t.Fatal(err)
	}
	private, err := readPrivateIdentity(profile, credentialFile, &p)
	if err != nil {
		t.Fatal(err)
	}
	root, err = resolveRoot(profile, root)
	if err != nil {
		t.Fatal(err)
	}
	if err = bindPath(profile, device, alias, root); err != nil {
		t.Fatal(err)
	}
	w, err := workspace.Open(root, owner, device, mount, v, private)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	d := deviceMount{workspace: w, verifier: v, owner: owner, device: device, mount: mount, profile: profile, out: io.Discard}
	scopes := []string{edge.ScopeFor(edge.Write), edge.ScopeFor(edge.Delete), edge.ScopeFor(edge.Exec), edge.ScopeFor(edge.Preview)}
	parent, err := identity.AgentRootGrant(owner, "dot", sid, "dot-default", 1, scopes, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel, err := keys[identity.Runtime].BindAgentPassport(t.Context(), parent, identity.DelegationSpec{DotID: "dot", SessionID: sid, AgentID: "dot-default", AgentVersion: 1, RunID: "run", LeaseEpoch: 2, Scopes: scopes}, func(context.Context, api.Scope, identity.Actor) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	sign := func(q edge.Request, approved ...identity.EdgeApprovalCheck) edge.Request {
		t.Helper()
		q.Owner, q.DeviceID, q.MountID, q.SessionID, q.RunID = owner, device, mount, sid, "run"
		q.AgentID, q.AgentVersion, q.LeaseEpoch, q.ToolCallID = "dot-default", 1, 2, "call-"+q.Operation
		q.Passport, err = identity.EdgePassportFromContext(ctx, q, approved...)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := sign(edge.Request{Operation: edge.Exec, Cwd: ".", Argv: []string{binary, "-test.run=^TestEdgeDeviceCommandHelper$", "--", "approved-command-test"}, ApprovalID: "approval"}, func(context.Context, edge.Request) error { return nil })
	write := sign(edge.Request{Operation: edge.Write, Path: "note.txt", Content: []byte("edited")})
	del := sign(edge.Request{Operation: edge.Delete, Path: "note.txt"})
	preview := sign(edge.Request{Operation: edge.Preview, Port: 3000})
	for _, req := range []edge.Request{write, del, command, preview} {
		if _, err = d.execute(ctx, req); !errors.Is(err, api.ErrForbidden) {
			t.Errorf("default mount accepted %s: %v", req.Operation, err)
		}
	}
	d.caps, err = mountCapabilities(true, true, "3000")
	if err != nil {
		t.Fatal(err)
	}
	if err = w.EnableWrites(filepath.Join(profile, "shadow-"+mount)); err != nil {
		t.Fatal(err)
	}
	changed := command
	changed.Argv = []string{binary}
	if _, err = d.execute(ctx, changed); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("tampered argv", err)
	}
	changed = command
	changed.ApprovalID = ""
	if _, err = d.execute(ctx, changed); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing approval", err)
	}
	if _, err := os.Stat(filepath.Join(root, "approved.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unexpected command side effect", err)
	}
	result, err := d.execute(ctx, command)
	if err != nil || result.ExitCode != 0 {
		t.Fatal("approved command", result.ExitCode, string(result.Stderr), err)
	}
	if _, err = d.execute(ctx, command); !errors.Is(err, api.ErrConflict) {
		t.Fatal("replayed command", err)
	}
	if b, err := os.ReadFile(filepath.Join(root, "approved.txt")); err != nil || string(b) != "ok" {
		t.Fatal("approved command did not execute inside mount", err)
	}
	if _, err = d.execute(ctx, preview); err != nil {
		t.Fatal("allowed preview", err)
	}
	if _, err = d.execute(ctx, sign(edge.Request{Operation: edge.Preview, Port: 5173})); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unlisted port", err)
	}
	port := web.Listener.Addr().(*net.TCPAddr).Port
	stream := edge.PreviewStream{Owner: owner, DeviceID: device, MountID: mount, Generation: "generation", BindingRevision: 1, SessionID: sid, RunID: "run", AgentID: "dot-default", AgentVersion: 1, Port: port}
	stream.Passport, err = keys[identity.Gateway].MintEdgePreview(stream, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.openPreview(ctx, stream); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("signed preview outside local allowlist", err)
	}
	d.caps.PreviewPorts = []int{port}
	other := stream
	other.SessionID = "foreign"
	if _, err := d.openPreview(ctx, other); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("tampered preview session", err)
	}
	conn, err := d.openPreview(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = io.WriteString(conn, "GET /preview-check HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || string(body) != "workspace preview" {
		t.Fatal("authenticated preview body", err)
	}
	file := filepath.Join(root, write.Path)
	if err = os.WriteFile(file, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err = d.execute(ctx, write)
	if err != nil || result.Checkpoint == nil {
		t.Fatal("write did not return a safety checkpoint", err)
	}
	if b, err := os.ReadFile(file); err != nil || !bytes.Equal(b, write.Content) {
		t.Fatal("write contents", err)
	}
	restore := func(digest string, out io.Writer) error {
		return localSnapshot(ctx, profile, restoreMutation, root, alias, sid, result.Checkpoint.ID, digest, true, web.Client(), out)
	}
	var review bytes.Buffer
	if err := restore("", &review); err != nil {
		t.Fatal("restore review", err)
	}
	fields := strings.Fields(review.String())
	if len(fields) < 2 || fields[len(fields)-2] != "--approve-sha256" || !edge.ValidCommandHash(fields[len(fields)-1]) {
		t.Fatal("missing exact local restore review")
	}
	if err := restore(strings.Repeat("0", 64), io.Discard); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unrelated restore approval", err)
	}
	if err := restore(fields[len(fields)-1], io.Discard); err != nil {
		t.Fatal("restore apply", err)
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "original" {
		t.Fatal("restored contents", err)
	}
}
