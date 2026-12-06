package hands

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestSchedulerErasureFencesOldCredentialsAndDeletesScopedJobs(t *testing.T) {
	ctx := t.Context()
	keys := testAuthorities(t)
	cfg := Config{HostID: "host", JobDir: t.TempDir(), BundleSource: skillbundle.NewMemory()}
	driver := NewMock()
	workload := func(role string) string {
		v, err := keys[role].MintWorkload(identity.Computerd)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	passport, err := keys[identity.Gateway].MintUserControl(alice, "session", api.DefaultAgentID, 1, []string{"computer:personal:desktop"})
	if err != nil {
		t.Fatal(err)
	}
	gateway := workload(identity.Gateway)
	scheduler := workload(identity.Scheduler)
	for i := 0; i < 2; i++ {
		func() {
			s, err := New(ctx, cfg, driver)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			handler, err := s.SignedHandler(keys[identity.Computerd], func(context.Context, api.Scope, identity.Actor) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			defer server.Close()
			erase := func(token, operation string) error {
				return wire.EraseOwner(ctx, server.Client(), server.URL, token, alice, operation)
			}
			client, err := wire.NewSignedClient(server.URL, func(_ context.Context, _ api.Scope, sid string, h http.Header) error {
				h.Set("Authorization", "Bearer "+gateway)
				h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(sid)))
				h.Set(identity.PassportHeader, passport)
				return nil
			}, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			view := func() error {
				_, err := client.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "session", Action: "view"})
				return err
			}
			if i == 0 {
				if err := view(); err != nil {
					t.Fatal(err)
				}
				for _, o := range []api.Scope{alice, bob} {
					if err := s.saveMaintenance(jobRecord{SubjectKey: wire.OwnerKey(o), OwnerKey: jobOwner(withJobRun(ctx, "run"), o), SessionID: "session", RequestHash: "test", Receipt: wire.JobReceipt{ID: digest("receipt", wire.OwnerKey(o)), Status: wire.JobSucceeded, Result: &wire.Result{Stdout: "sensitive output"}}}); err != nil {
						t.Fatal(err)
					}
				}
				for _, token := range []string{gateway, workload(identity.Runtime), "invalid"} {
					if err := erase(token, "erase-1"); !errors.Is(err, api.ErrForbidden) {
						t.Fatalf("wrong issuer erased computer: %v", err)
					}
				}
				leave, err := s.jobs.enter(wire.OwnerKey(alice))
				if err != nil {
					t.Fatal(err)
				}
				if err := erase(scheduler, "erase-1"); !errors.Is(err, api.ErrConflict) {
					t.Fatalf("acknowledged during an admitted request: %v", err)
				}
				leave()
			}
			if err := erase(scheduler, "erase-1"); err != nil {
				t.Fatal(err)
			}
			if err := erase(scheduler, "erase-1"); err != nil {
				t.Fatal(err)
			}
			if err := view(); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("credential recreated erased workspace: %v", err)
			}
			if err := erase(scheduler, "different"); !errors.Is(err, api.ErrConflict) {
				t.Fatalf("accepted conflicting operation: %v", err)
			}
			if _, err := os.Stat(filepath.Join(s.jobs.dir, wire.OwnerKey(alice))); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("owner receipt directory survived: %v", err)
			}
			if _, err := os.Stat(filepath.Join(s.jobs.dir, wire.OwnerKey(bob))); err != nil {
				t.Fatal("deleted other tenant", err)
			}
		}()
	}
}
