package edgeregistry

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestSQLDeviceRegistryReplicas(t *testing.T) {
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
		if dsn == "" {
			t.Skip("set the database test DSN to run registry replica tests")
		}
		a, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		b, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		r1, r2 := NewPostgres(a), NewPostgres(b)
		users := store.NewPostgres(a)
		id := make([]byte, 12)
		if _, err = rand.Read(id); err != nil {
			t.Fatal(err)
		}
		tenant := "edge-registry-" + hex.EncodeToString(id)
		owners := [2]api.Scope{{TenantID: tenant + "-a", UserID: "same"}, {TenantID: tenant + "-b", UserID: "same"}}
		var sessions [2]string
		ctx := t.Context()
		for i, o := range owners {
			_, sess, err := users.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			sessions[i] = sess.ID
		}
		ticket, poll := beginPair(t, r1)
		view, err := r2.PairInfo(ctx, owners[0], ticket.UserCode)
		if err != nil {
			t.Fatal(err)
		}
		type result struct {
			n    int
			err  error
			pair edge.PairResult
		}
		replies := make(chan result, 2)
		start := make(chan struct{})
		for i, r := range []edge.Registry{r1, r2} {
			go func() {
				<-start
				replies <- result{n: i, err: r.Approve(ctx, owners[i], ticket.UserCode, view.Fingerprint)}
			}()
		}
		close(start)
		winner := -1
		for range 2 {
			v := <-replies
			if v.err == nil {
				if winner != -1 {
					t.Fatal("both approvals succeeded")
				}
				winner = v.n
			} else if !errors.Is(v.err, api.ErrForbidden) {
				t.Fatal(v.err)
			}
		}
		if winner < 0 {
			t.Fatal("no approval won")
		}
		owner, other := owners[winner], owners[1-winner]
		if err = r2.Approve(ctx, owner, ticket.UserCode, view.Fingerprint); err != nil {
			t.Fatalf("approval retry: %v", err)
		}
		if err = r1.Approve(ctx, owner, ticket.UserCode, strings.Repeat("0", 64)); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("approval retry accepted a different fingerprint: %v", err)
		}
		if _, err = r2.PairInfo(ctx, other, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("another tenant can look up an approved pair: %v", err)
		}
		upper := api.Scope{TenantID: strings.ToUpper(owner.TenantID), UserID: owner.UserID}
		if _, err = r2.PairInfo(ctx, upper, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("lookup folded distinct tenant identities: %v", err)
		}
		if got, err := r2.PairInfo(ctx, owner, ticket.UserCode); err != nil || got.Fingerprint != view.Fingerprint {
			t.Fatalf("owner cannot reload approved pairing: %v", err)
		}
		if d, err := r1.Devices(ctx, owner); err != nil || len(d) != 0 {
			t.Fatalf("approval created a device before proof: %+v %v", d, err)
		}
		start = make(chan struct{})
		for _, r := range []edge.Registry{r1, r2} {
			go func() { <-start; p, err := r.Poll(ctx, poll); replies <- result{err: err, pair: p} }()
		}
		close(start)
		var device string
		for range 2 {
			v := <-replies
			if v.err != nil || v.pair.Status != edge.Approved || v.pair.DeviceID == "" || v.pair.UserID != owner.UserID || v.pair.TenantID != owner.TenantID {
				t.Fatalf("both signed polls must recover the approved identity: %v", v.err)
			}
			if device != "" && device != v.pair.DeviceID {
				t.Fatal("duplicate enrollment across replicas")
			}
			device = v.pair.DeviceID
		}
		if d, err := r2.Devices(ctx, owner); err != nil || len(d) != 1 || d[0].DeviceID != device {
			t.Fatalf("directory contains duplicate enrollments: %+v %v", d, err)
		}
		forged := edge.PairPoll{PairID: poll.PairID, Signature: make([]byte, len(poll.Signature))}
		if got, err := r2.Poll(ctx, forged); !errors.Is(err, api.ErrForbidden) || got.UserID != "" || got.DeviceID != "" {
			t.Fatalf("unsigned recovery: %+v %v", got, err)
		}
		identity, err := r1.DeviceIdentity(ctx, device)
		if err != nil || identity.Owner != owner {
			t.Fatal(identity.Owner, err)
		}
		if ds, err := r2.Devices(ctx, other); err != nil || len(ds) != 0 {
			t.Fatalf("cross-tenant directory %+v %v", ds, err)
		}
		mountSpec := edge.MountSpec{Alias: "src", RootPathDisplay: "src", ExecPolicy: edge.ReadOnly}
		checkMountCapabilities(t, r2, owner, device)
		mount, err := r1.RegisterMount(ctx, owner, device, mountSpec)
		if err != nil {
			t.Fatal(err)
		}
		target := edge.Target{DeviceID: device, MountID: mount.MountID}
		checkBindingRevision(t, r1, owner, sessions[winner], target)
		if err = r1.Bind(ctx, other, sessions[1-winner], target); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("foreign device accepted: %v", err)
		}
		if err = r1.Bind(ctx, owner, sessions[1-winner], target); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("foreign session accepted: %v", err)
		}
		until := time.Now().UTC().Add(time.Minute)
		for i, conn := range []string{"first", "second"} {
			if err = []edge.Registry{r1, r2}[i].Presence(ctx, owner, device, "gateway", conn, mount.MountID, until, "connect"); err != nil {
				t.Fatal(err)
			}
		}
		if err = r1.Presence(ctx, owner, device, "gateway", "first", mount.MountID, until, "disconnect"); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("stale disconnect: %v", err)
		}
		ds, err := r1.Devices(ctx, owner)
		if err != nil || len(ds) != 1 || !ds[0].Online || len(ds[0].Mounts) != 2 || !ds[0].Mounts[1].Online {
			t.Fatalf("presence projection: %+v %v", ds, err)
		}
		if err = r2.Bind(ctx, owner, sessions[winner], target); err != nil {
			t.Fatal(err)
		}
		start = make(chan struct{})
		go func() { <-start; replies <- result{n: 0, err: r1.Bind(ctx, owner, sessions[winner], target)} }()
		go func() { <-start; replies <- result{n: 1, err: r2.RevokeMount(ctx, owner, device, mount.MountID)} }()
		close(start)
		for range 2 {
			v := <-replies
			if v.err != nil && (v.n == 1 || !errors.Is(v.err, api.ErrForbidden)) {
				t.Fatal(v.err)
			}
		}
		if got, err := r1.Binding(ctx, owner, sessions[winner]); err != nil || got != (edge.Target{}) {
			t.Fatalf("binding after revoke %+v %v", got, err)
		}
		if _, err = r1.RegisterMount(ctx, owner, device, mountSpec); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("revoked alias reused: %v", err)
		}
		if err = r2.Revoke(ctx, owner, device); err != nil {
			t.Fatal(err)
		}
		if _, err = r1.DeviceIdentity(ctx, device); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("revoked identity remained active: %v", err)
		}
		if got, err := r1.Poll(ctx, poll); !errors.Is(err, api.ErrForbidden) || got.DeviceID != "" || got.UserID != "" {
			t.Fatalf("poll recovered a revoked device: %+v %v", got, err)
		}
		if err = r2.Approve(ctx, owner, ticket.UserCode, view.Fingerprint); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("revoked approval accepted: %v", err)
		}
		if _, err = r2.PairInfo(ctx, owner, ticket.UserCode); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("revoked pair remains discoverable: %v", err)
		}
		expired, pending := beginPair(t, r2)
		expiredView, err := r1.PairInfo(ctx, owner, expired.UserCode)
		if err != nil {
			t.Fatal(err)
		}
		if err = r1.Approve(ctx, owner, expired.UserCode, expiredView.Fingerprint); err != nil {
			t.Fatal(err)
		}
		created, err := r2.Poll(ctx, pending)
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.ExecContext(ctx, "UPDATE edge_pair_requests SET expires_at=$1 WHERE handle_hash=$2", time.Now().UTC().Add(-time.Minute), digest(expired.PairID))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = r1.Poll(ctx, pending); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("expired poll: %v", err)
		}
		if err = r2.Approve(ctx, owner, expired.UserCode, expiredView.Fingerprint); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("expired approval accepted: %v", err)
		}
		if _, err = r2.PairInfo(ctx, owner, expired.UserCode); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("expired pair remains discoverable: %v", err)
		}
		if err = r1.Revoke(ctx, owner, created.DeviceID); err != nil {
			t.Fatal(err)
		}
	})
}
