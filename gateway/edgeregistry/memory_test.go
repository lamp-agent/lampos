package edgeregistry

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
)

func beginPair(t *testing.T, r edge.Registry) (edge.PairTicket, edge.PairPoll) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := r.Start(t.Context(), edge.PairStart{DeviceName: "Workstation", OSArch: "linux/amd64", PublicKey: public})
	if err != nil {
		t.Fatal(err)
	}
	if ticket.PairID == ticket.UserCode || ticket.ExpiresAt.Before(time.Now()) || time.Until(ticket.ExpiresAt) > 5*time.Minute {
		t.Fatal("invalid ticket lifetime or separation")
	}
	return ticket, edge.PairPoll{PairID: ticket.PairID, Signature: ed25519.Sign(private, edge.PairProofMessage(ticket.PairID))}
}

// Exercise the same capability change and generation fences on both stores.
func checkMountCapabilities(t *testing.T, r edge.Registry, owner api.Scope, device string) {
	t.Helper()
	ctx := t.Context()
	until := time.Now().Add(time.Minute)
	spec := edge.MountSpec{Alias: "scoped", RootPathDisplay: "scoped", ExecPolicy: edge.ReadOnly}
	mount, err := r.RegisterMount(ctx, owner, device, spec)
	if err != nil {
		t.Fatal(err)
	}
	target := edge.Target{DeviceID: device, MountID: mount.MountID}
	caps, err := r.MountCapabilities(ctx, owner, target)
	if err != nil || !caps.Allows(edge.Read, 0) || caps.Allows(edge.Write, 0) || caps.Allows(edge.Delete, 0) || caps.Allows(edge.Exec, 0) || caps.Allows(edge.Preview, 3000) {
		t.Fatal("legacy mount grants", caps, err)
	}
	if _, err := r.MountCapabilities(ctx, api.Scope{TenantID: owner.TenantID + "-foreign", UserID: owner.UserID}, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-tenant capability lookup", err)
	}
	if err := r.Presence(ctx, owner, device, "gw", "reader", target.MountID, until, "connect"); err != nil {
		t.Fatal(err)
	}
	spec.ExecPolicy = edge.LocalOptIn
	spec.Capabilities = edge.Capabilities{Read: true, Write: true, Exec: true, PreviewPorts: []int{3000}}
	mount, err = r.RegisterMount(ctx, owner, device, spec)
	if err != nil {
		t.Fatal(err)
	}
	mount.Capabilities.PreviewPorts[0] = 5173
	if err := r.Presence(ctx, owner, device, "gw", "delayed-reader", target.MountID, until, "connect"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("stale signed registration acquired the new grants", err)
	}
	if err := r.Presence(ctx, owner, device, "gw", "writer", target.MountID, until, "connect", spec.Capabilities); err != nil {
		t.Fatal(err)
	}
	id, err := r.DeviceIdentity(ctx, device)
	if err != nil || id.ConnectionID != "writer" || !id.Capabilities.Allows(edge.Write, 0) || !id.Capabilities.Allows(edge.Exec, 0) || !id.Capabilities.Allows(edge.Preview, 3000) || id.Capabilities.Allows(edge.Preview, 5173) {
		t.Fatal("incorrect advertised grants", id, err)
	}
	spec.ExecPolicy, spec.Capabilities = edge.ReadOnly, edge.Capabilities{}
	if _, err := r.RegisterMount(ctx, owner, device, spec); err != nil {
		t.Fatal(err)
	}
	if err := r.Presence(ctx, owner, device, "gw", "writer", target.MountID, until, "refresh"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("retired generation refreshed", err)
	}
	id, err = r.DeviceIdentity(ctx, device)
	if err != nil || id.ConnectionID != "" || id.Capabilities.Allows(edge.Exec, 0) {
		t.Fatal("retired exec authority", id, err)
	}
	if err := r.RevokeMount(ctx, owner, device, target.MountID); err != nil {
		t.Fatal(err)
	}
	if _, err := r.MountCapabilities(ctx, owner, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked mount advertised", err)
	}
}

func checkBindingRevision(t *testing.T, r edge.Registry, owner api.Scope, session string, target edge.Target) {
	t.Helper()
	ctx := t.Context()
	bind := func(to edge.Target) {
		t.Helper()
		if err := r.Bind(ctx, owner, session, to); err != nil {
			t.Fatal(err)
		}
	}
	current := func() uint64 {
		t.Helper()
		rev, err := r.BindingRevision(ctx, owner, session, target)
		if err != nil || rev == 0 {
			t.Fatal("invalid revision", rev, err)
		}
		return rev
	}
	bind(target)
	first := current()
	bind(target)
	if rev := current(); rev != first {
		t.Fatal("idempotent bind changed grant", rev)
	}
	bind(edge.Target{})
	if rev, err := r.BindingRevision(ctx, owner, session, target); rev != 0 || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unbound grant remained usable", rev, err)
	}
	bind(target)
	if rev := current(); rev <= first {
		t.Fatal("regrant revived earlier authorization", rev)
	}
	if rev, err := r.BindingRevision(ctx, owner, session, edge.Target{DeviceID: target.DeviceID, MountID: edge.MountID(target.DeviceID, "different")}); rev != 0 || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revision leaked to another target", rev, err)
	}
}

func TestMemoryConsentAndScope(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "a", UserID: "dev"}
	foreign := api.Scope{TenantID: "b", UserID: "dev"}
	const session = "9b0135bc-8c9e-43db-8407-cff00a5180d9"
	r := NewMemory(func(ctx context.Context, o api.Scope, id string) (harness.Session, error) {
		if o != owner || id != session {
			return harness.Session{}, api.ErrForbidden
		}
		return harness.Session{Owner: o, ID: id}, nil
	})
	ticket, poll := beginPair(t, r)
	if pending, err := r.Poll(ctx, poll); err != nil || pending.Status != edge.Pending || pending.DeviceID != "" || pending.UserID != "" {
		t.Fatalf("pending %+v %v", pending, err)
	}
	view, err := r.PairInfo(ctx, owner, ticket.UserCode)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Approve(ctx, owner, ticket.UserCode, strings.Repeat("0", 64)); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("wrong fingerprint: %v", err)
	}
	if err = r.Approve(ctx, owner, ticket.UserCode, view.Fingerprint); err != nil {
		t.Fatal(err)
	}
	if err = r.Approve(ctx, owner, ticket.UserCode, view.Fingerprint); err != nil {
		t.Fatalf("approval retry after lost response: %v", err)
	}
	if _, err = r.PairInfo(ctx, owner, ticket.UserCode); err != nil {
		t.Fatal("owner could not recover approval page", err)
	}
	if _, err = r.PairInfo(ctx, foreign, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("another owner saw accepted code", err)
	}
	if err = r.Approve(ctx, foreign, ticket.UserCode, view.Fingerprint); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("consent stolen: %v", err)
	}
	if ds, err := r.Devices(ctx, owner); err != nil || len(ds) != 0 {
		t.Fatal("identity activated without proof")
	}
	bad := poll
	bad.Signature = make([]byte, ed25519.SignatureSize)
	if _, err = r.Poll(ctx, bad); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("invalid proof: %v", err)
	}
	var successes atomic.Int32
	ids := make(chan string, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, e := r.Poll(ctx, poll)
			if e == nil {
				if result.Status != edge.Approved || result.TenantID != owner.TenantID || result.UserID != owner.UserID {
					t.Errorf("wrong enrollment %+v", result)
				}
				ids <- result.DeviceID
				successes.Add(1)
			} else {
				t.Errorf("unexpected poll error %v", e)
			}
		}()
	}
	wg.Wait()
	if successes.Load() != 8 {
		t.Fatal("signed polls did not all recover the receipt")
	}
	close(ids)
	id := <-ids
	for other := range ids {
		if other != id {
			t.Fatal("a retry enrolled a second identity")
		}
	}
	if ds, e := r.Devices(ctx, owner); e != nil || len(ds) != 1 {
		t.Fatal("device enrolled more than once", e)
	}
	if ds, e := r.Devices(ctx, foreign); e != nil || len(ds) != 0 {
		t.Fatal("cross-tenant directory disclosure")
	}
	if e := r.Revoke(ctx, foreign, id); !errors.Is(e, api.ErrForbidden) {
		t.Fatal("cross-tenant revoke", e)
	}
	checkMountCapabilities(t, r, owner, id)
	register := func(alias string) edge.Mount {
		m, e := r.RegisterMount(ctx, owner, id, edge.MountSpec{Alias: alias, RootPathDisplay: alias, ExecPolicy: edge.ReadOnly})
		if e != nil {
			t.Fatal(e)
		}
		return m
	}
	a, b := register("repo"), register("other")
	target := edge.Target{DeviceID: id, MountID: a.MountID}
	checkBindingRevision(t, r, owner, session, target)
	if err = r.Bind(ctx, foreign, session, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-tenant bind", err)
	}
	if err = r.Bind(ctx, owner, session, target); err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(30 * time.Second)
	if err = r.Presence(ctx, owner, id, "gw-A", "a", a.MountID, exp, "connect"); err != nil {
		t.Fatal(err)
	}
	if err = r.Presence(ctx, owner, id, "gw-B", "b", b.MountID, exp, "connect"); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"refresh", "disconnect"} {
		if err = r.Presence(ctx, owner, id, "gw-A", "a", a.MountID, exp, action); !errors.Is(err, api.ErrConflict) {
			t.Fatal("obsolete generation changed presence")
		}
	}
	if _, err = r.Binding(ctx, owner, session); !errors.Is(err, api.ErrConflict) {
		t.Fatal("reconnect with another mount satisfied old binding")
	}
	if err = r.Bind(ctx, owner, session, target); !errors.Is(err, api.ErrConflict) {
		t.Fatal("bound wrong connected mount")
	}
	devs, err := r.Devices(ctx, owner)
	if err != nil || len(devs) != 1 || !devs[0].Online || len(devs[0].Mounts) != 3 {
		t.Fatalf("%+v %v", devs, err)
	}
	for _, m := range devs[0].Mounts {
		if m.Online != (m.MountID == b.MountID) {
			t.Fatal("incorrect online mount", m)
		}
	}
	if err = r.RevokeMount(ctx, owner, id, b.MountID); err != nil {
		t.Fatal(err)
	}
	if _, err = r.RegisterMount(ctx, owner, id, b.MountSpec); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked mount reopened", err)
	}
	if err = r.Revoke(ctx, owner, id); err != nil {
		t.Fatal(err)
	}
	if _, err = r.DeviceIdentity(ctx, id); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked key remained active", err)
	}
	if _, err = r.Poll(ctx, poll); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("retry revived revoked device: %v", err)
	}
	if err = r.Approve(ctx, owner, ticket.UserCode, view.Fingerprint); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked identity reapproved: %v", err)
	}
	if _, err = r.PairInfo(ctx, owner, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked approval still visible: %v", err)
	}
	if err = r.Presence(ctx, owner, id, "gw-A", "a", a.MountID, exp, "connect"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked device reconnected", err)
	}
	if got, err := r.Binding(ctx, owner, session); err != nil || got != (edge.Target{}) {
		t.Fatal("revoked binding persisted", got, err)
	}
}

func TestPairingExpiryAndInput(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "a", UserID: "b"}
	r := NewMemory(nil)
	for _, key := range [][]byte{make([]byte, ed25519.PublicKeySize), {1}, {1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}} {
		if _, err := r.Start(ctx, edge.PairStart{DeviceName: "host", OSArch: "linux/amd64", PublicKey: key}); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("accepted degenerate key", err)
		}
	}
	ticket, poll := beginPair(t, r)
	mem := r.(*registry).backend.(*memory)
	mem.pairs[string(digest(ticket.PairID))].ExpiresAt = time.Now().Add(-time.Second)
	if _, err := r.Poll(ctx, poll); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("expired poll accepted")
	}
	if _, err := r.PairInfo(ctx, o, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("expired approval permitted")
	}
	if _, err := r.RegisterMount(ctx, o, "9b0135bc-8c9e-43db-8407-cff00a5180d9", edge.MountSpec{Alias: "repo", RootPathDisplay: "repo", ExecPolicy: "FULL_AUTO"}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("unsupported policy accepted", err)
	}
}

func TestRegistryRejectsLocalPathsInMountMetadata(t *testing.T) {
	r := NewMemory(nil)
	o := api.Scope{TenantID: "tenant", UserID: "user"}
	for _, display := range []string{"/home/example/repo", `C:\Users\example\repo`, `\\server\workspace`, "project/repo", "file:///home/example/repo", "another-alias"} {
		_, err := r.RegisterMount(t.Context(), o, "9b0135bc-8c9e-43db-8407-cff00a5180d9", edge.MountSpec{Alias: "repo", RootPathDisplay: display, ExecPolicy: edge.ReadOnly})
		if !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted private mount metadata %q: %v", display, err)
		}
	}
}
