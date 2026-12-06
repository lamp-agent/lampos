package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type fixture struct {
	root        string
	w           *Workspace
	sign        func(operation, name string) edge.Request
	signRequest func(edge.Request) edge.Request
}

func newFixture(t *testing.T, protected ...fs.FileInfo) fixture {
	t.Helper()
	base := t.TempDir()
	dir := filepath.Join(base, "mount")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Put signed timestamps in the past relative to the process wall clock.
	// An authorized read must use the verifier's remaining monotonic deadline.
	anchor := time.Now()
	now := func() time.Time { return anchor.Add(time.Since(anchor) - 2*time.Minute) }
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(now)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := keys[identity.Gateway].EdgePublicJWKS()
	if err != nil {
		t.Fatal(err)
	}
	v, err := identity.NewEdgeVerifierWithClock(jwks, now)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "t1", UserID: "u"}
	w, err := Open(dir, owner, "d1", "m1", v, protected...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	scopes := []string{edge.ScopeFor(edge.Read), edge.ScopeFor(edge.List), edge.ScopeFor(edge.Write), edge.ScopeFor(edge.Delete), edge.ScopeFor(edge.Preview), edge.ScopeFor(edge.Exec)}
	src, err := identity.AgentRootGrant(owner, "dot", "s", "dot-default", 1, scopes, 0)
	if err != nil {
		t.Fatal(err)
	}
	spec := identity.DelegationSpec{DotID: "dot", SessionID: "s", AgentID: "dot-default", AgentVersion: 1, RunID: "r", LeaseEpoch: 2, Scopes: scopes}
	ctx, cancel, err := keys[identity.Runtime].BindAgentPassport(t.Context(), src, spec, func(context.Context, api.Scope, identity.Actor) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cancel)
	signRequest := func(r edge.Request) edge.Request {
		t.Helper()
		r.Owner, r.DeviceID, r.MountID = owner, "d1", "m1"
		r.SessionID, r.RunID, r.AgentID, r.AgentVersion, r.LeaseEpoch = "s", "r", "dot-default", 1, 2
		var err error
		r.Passport, err = identity.EdgePassportFromContext(ctx, r, func(context.Context, edge.Request) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	sign := func(op, name string) edge.Request {
		return signRequest(edge.Request{Operation: op, Path: name, ToolCallID: "call"})
	}
	return fixture{dir, w, sign, signRequest}
}

func TestReadOnlyEdgeWorkspace(t *testing.T) {
	f := newFixture(t)
	if err := os.Mkdir(filepath.Join(f.root, "dir"), 0700); err != nil {
		t.Fatal(err)
	}
	content := bytes.Repeat([]byte("a"), edge.MaxReadBytes+1)
	if err := os.WriteFile(filepath.Join(f.root, "dir", "file.txt"), content, 0600); err != nil {
		t.Fatal(err)
	}
	ls, err := f.w.Execute(t.Context(), f.sign(edge.List, "."))
	if err != nil || len(ls.Entries) != 1 || !ls.Entries[0].Directory || ls.Entries[0].Name != "dir" {
		t.Fatalf("root listing %+v %v", ls, err)
	}
	ls, err = f.w.Execute(t.Context(), f.sign(edge.List, "dir"))
	if err != nil || len(ls.Entries) != 1 || ls.Entries[0].Size != int64(len(content)) {
		t.Fatal("metadata", ls, err)
	}
	r := f.sign(edge.Read, "dir/file.txt")
	out, err := f.w.Execute(t.Context(), r)
	if err != nil || !out.Truncated || !bytes.Equal(out.Content, content[:edge.MaxReadBytes]) {
		t.Fatal("bounded read", len(out.Content), err)
	}
	exact := content[:edge.MaxReadBytes]
	if err := os.WriteFile(filepath.Join(f.root, "dir", "file.txt"), exact, 0600); err != nil {
		t.Fatal(err)
	}
	out, err = f.w.Execute(t.Context(), r)
	if err != nil || out.Truncated || !bytes.Equal(out.Content, exact) {
		t.Fatal("exact read", len(out.Content), err)
	}
	_, err = f.w.Execute(t.Context(), f.sign(edge.Read, "missing"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	for i := 0; i < edge.MaxEntries+3; i++ {
		if err := os.WriteFile(filepath.Join(f.root, fmt.Sprintf("a%d", i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	ls, err = f.w.Execute(t.Context(), f.sign(edge.List, "."))
	if err != nil || len(ls.Entries) != edge.MaxEntries || !ls.Truncated {
		t.Fatal("bounded listing", len(ls.Entries), err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.w.Execute(canceled, r); !errors.Is(err, context.Canceled) {
		t.Fatal("cancel", err)
	}
	for _, p := range []string{"../outside", "dir/../file", "/etc/hosts", `C:\Windows`, `dir\a`, "foo:stream", "bad.", "CON", "lpt¹.txt", "file\x00", "file?x"} {
		q := r
		q.Path = p
		if _, err := f.w.Execute(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("unsafe path %q: %v", p, err)
		}
	}
	for _, op := range []string{"proxy", "shell", "command"} {
		q := r
		q.Operation = op
		if _, err := f.w.Execute(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("unsupported operation %q: %v", op, err)
		}
	}
	q := r
	q.MountID = "m2"
	if _, err := f.w.Execute(t.Context(), q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("other mount", err)
	}
}

func TestEdgeWorkspaceHardLink(t *testing.T) {
	f := newFixture(t)
	outside := filepath.Join(filepath.Dir(f.root), "outside")
	if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(outside, filepath.Join(f.root, "shared")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "shared")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("hard link", err)
	}
	out, err := f.w.Execute(t.Context(), f.sign(edge.List, "."))
	if err != nil || len(out.Entries) != 0 {
		t.Fatal("hard link listed", err)
	}
}

func TestEdgeWorkspaceHidesMovedDeviceCredential(t *testing.T) {
	state := t.TempDir()
	credential := filepath.Join(state, "pairing.json")
	if err := os.WriteFile(credential, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	handle, err := os.Open(credential)
	if err != nil {
		t.Fatal(err)
	}
	protected, err := handle.Stat()
	handle.Close()
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, protected)
	renamed := filepath.Join(f.root, "notes.txt")
	if err := os.Rename(credential, renamed); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credential, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "notes.txt")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("moved private credential readable", err)
	}
	out, err := f.w.Execute(t.Context(), f.sign(edge.List, "."))
	if err != nil || len(out.Entries) != 0 {
		t.Fatal("moved private credential listed", err)
	}
}

func TestEdgeWorkspaceSymlinkAndConcurrentReplacement(t *testing.T) {
	f := newFixture(t)
	outside := filepath.Join(filepath.Dir(f.root), "private")
	if err := os.Mkdir(outside, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "x"), []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	regular := filepath.Join(f.root, "x")
	if err := os.WriteFile(regular, []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(f.root, "s")
	if err := os.Symlink(outside, alias); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlink requires local permission: %v", err)
		}
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "s/x")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("parent symlink", err)
	}
	if err := os.Symlink("x", filepath.Join(f.root, "alias")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.w.Execute(t.Context(), f.sign(edge.Read, "alias")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("alias", err)
	}
	entries, err := f.w.Execute(t.Context(), f.sign(edge.List, "."))
	if err != nil || slices.ContainsFunc(entries.Entries, func(e edge.Entry) bool { return e.Name != "x" }) {
		t.Fatal("linked directory listed", err)
	}

	read := f.sign(edge.Read, "x")
	var wg sync.WaitGroup
	swaps := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 70; i++ {
			dummy := filepath.Join(f.root, "staged")
			if err := os.Symlink(filepath.Join(outside, "x"), dummy); err != nil {
				return
			}
			if err := os.Rename(dummy, regular); err != nil {
				return
			}
			if err := os.WriteFile(dummy, []byte("ok"), 0600); err != nil {
				return
			}
			if err := os.Rename(dummy, regular); err != nil {
				return
			}
			swaps++
		}
	}()
	for i := 0; i < 100; i++ {
		out, err := f.w.Execute(t.Context(), read)
		if err == nil && string(out.Content) != "ok" {
			t.Error("content escaped the mount")
			break
		}
	}
	wg.Wait()
	if runtime.GOOS != "windows" && swaps != 70 {
		t.Fatalf("only %d concurrent replacements executed", swaps)
	}
}
