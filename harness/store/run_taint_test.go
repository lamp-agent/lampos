package store

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

func TestHandoffTaintIsolation(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var repo runRepository = NewMemory()
			if backend == "postgres" {
				repo, _ = isolatedDispatchPools(t)
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: newID(), UserID: "member"}
			_, room, err := repo.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			e, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: room.DotID, SessionID: room.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
			if err != nil {
				t.Fatal(err)
			}
			room.LastSeq = e.Seq
			forged, err := ifc.NewState()
			if err != nil {
				t.Fatal(err)
			}
			forged.Seed(nil, []string{"other.example"})
			input := Run{ID: newID(), Owner: owner, SessionID: room.ID, Input: json.RawMessage("{}"), TaintState: forged}
			admitted, err := repo.CreateRun(ctx, input)
			if err != nil || admitted.TaintState.BoundaryNonce == forged.BoundaryNonce || len(admitted.TaintState.TrustedDomains) != 0 {
				t.Fatal("admission adopted caller-controlled IFC state", err)
			}
			retry, err := repo.CreateRun(ctx, input)
			if err != nil || retry.TaintState.BoundaryNonce != admitted.TaintState.BoundaryNonce {
				t.Fatal("retry replaced boundary", err)
			}
			claim, err := repo.ClaimRun(ctx, "parent", time.Minute)
			if err != nil || claim == nil {
				t.Fatal("claim", err)
			}
			state := claim.TaintState.Clone()
			state.Seed(nil, []string{"owner.example"})
			state.Taint(2, "web_search")
			state.SearchURLHashes = []string{strings.Repeat("a", 64)}
			if err := repo.SaveTaint(ctx, *claim, state); err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{state.BoundaryNonce: true}
			for _, c := range []context.Context{WithRunFence(ctx, *claim), WithParentTaint(ctx, state)} {
				child, err := harness.Spawn(room, e, newID())
				if err != nil {
					t.Fatal(err)
				}
				run, err := repo.CreateChildRun(c, child, Run{ID: newID(), Owner: owner, SessionID: child.ID, Input: json.RawMessage("{}")})
				if err != nil {
					t.Fatal(err)
				}
				got := run.TaintState
				if got.Validate() != nil || !got.IsTainted || got.TaintedAtStep != 0 || !slices.Equal(got.TaintSources, state.TaintSources) ||
					seen[got.BoundaryNonce] || len(got.TrustedDomains) != 0 || len(got.SearchURLHashes) != 0 {
					t.Fatal("handoff lost restrictions or inherited run-specific grants")
				}
				seen[got.BoundaryNonce] = true
			}
		})
	}
}
