package gateway

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestWorkspaceMutationRequiresManualScopeAndExactResolution(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	s := &service{repo: db, agents: db.AgentRegistry(), hands: &handsAdapter{}}
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	_, primary, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	check := func(available bool) uint64 {
		t.Helper()
		gen, usable, err := db.MutationGeneration(ctx, owner, primary.ID)
		if err != nil || usable != available {
			t.Fatalf("generation=%d usable=%v err=%v", gen, usable, err)
		}
		return gen
	}
	before := check(true)
	if _, err := s.beginComputerMutation(ctx, owner, "operation"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing manual grant", err)
	}
	bound, err := s.userComputerContext(ctx, owner, "", hands.ResetComputerScope)
	if err != nil {
		t.Fatal(err)
	}
	foreign := api.Scope{TenantID: "other", UserID: owner.UserID}
	if _, err = s.beginComputerMutation(bound, foreign, "operation"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("cross-tenant grant", err)
	}
	q := controlRequest{Owner: owner, ID: primary.ID, MutationID: "operation", ControlScope: "computer:personal:status"}
	if err := s.controlComputerMutation(ctx, "BeginComputerMutation", q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("status admitted as writer", err)
	}
	if before != check(true) {
		t.Fatal("rejected actions modified the generation")
	}
	lost := errors.New("fixture transport failure")
	err = s.maintainWorkspace(bound, owner, "operation", func() error {
		if check(false) <= before {
			t.Fatal("write started before invalidating reads")
		}
		return lost
	})
	if !errors.Is(err, lost) {
		t.Fatal(err)
	}
	uncertain := check(false)
	q.Owner, q.ControlScope = foreign, hands.ResetComputerScope
	if err := s.controlComputerMutation(ctx, "FinishComputerMutation", q); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign cleanup", err)
	}
	// An unrelated reset cannot resolve the lost operation's receipt.
	if err = s.maintainWorkspace(bound, owner, "other", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	check(false)
	retry, cancel := context.WithCancel(bound)
	defer cancel()
	if err = s.maintainWorkspace(retry, owner, "operation", func() error {
		check(false)
		cancel() // The host finished just as the public request disconnected.
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if check(true) <= uncertain {
		t.Fatal("confirmed completion did not advance generation")
	}
	refused := hands.StatusError{Code: http.StatusConflict}
	if err := s.maintainWorkspace(bound, owner, "refused", func() error { return refused }); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	check(true)
}
