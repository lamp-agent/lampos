package storetest

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func ExerciseTaintTakeover(t *testing.T, a, b RunRepository, expire func(string)) {
	t.Helper()
	ctx := t.Context()
	first := ClaimInnerFixture(t, ctx, a)
	nonce := first.TaintState.BoundaryNonce
	if first.TaintState.Validate() != nil || first.TaintState.IsTainted {
		t.Fatal("invalid initial IFC state")
	}
	seed := first.TaintState.Clone()
	seed.Seed([]string{"https://owner.example/"}, nil)
	if err := a.SaveTaint(ctx, first, seed); err != nil {
		t.Fatal(err)
	}
	// The step is committed from the original claim. It must not write its
	// stale pre-seeding snapshot over the more recent IFC record.
	active, err := a.CommitRunStep(ctx, first, contracts.RunStep{Status: contracts.RunRunning, Checkpoint: json.RawMessage(`{"phase":"TOOL_DISPATCHING"}`)})
	if err != nil || !slices.Equal(active.TaintState.TrustedDomains, []string{"owner.example"}) {
		t.Fatal("checkpoint dropped owner grant", err)
	}
	if err = b.SaveTaint(ctx, first, seed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale checkpoint admitted", err)
	}
	foreign := active
	foreign.Owner.TenantID = "another"
	if err = b.SaveTaint(ctx, foreign, seed); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatal("wrong tenant changed IFC state", err)
	}
	call := InnerFixtureCall(1)
	call.Name, call.SideEffectClass = "web_search", string(api.ReadOnly)
	if _, fresh, err := a.BeginInnerCall(ctx, active, call); err != nil || !fresh {
		t.Fatal("missing dispatch intent", err)
	}
	// Two workers present snapshots from the same step. Both source records
	// must survive even when the updates arrive in reverse order.
	results := make(chan error, 2)
	for i, writer := range []RunRepository{a, b} {
		update := seed.Clone()
		update.Taint(1, []string{"web_search", "web_fetch"}[i])
		if i == 0 {
			update.SearchURLHashes = []string{strings.Repeat("d", 64)}
		}
		go func() { results <- writer.SaveTaint(ctx, active, update) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if err := a.SaveTaint(ctx, active, seed); err != nil {
		t.Fatal("merge of a stale clean snapshot", err)
	}
	output := json.RawMessage(`{"content":"external"}`)
	if err := a.CompleteInnerCall(ctx, active, call, output, false); err != nil {
		t.Fatal(err)
	}
	expire(active.ID)
	if err = a.SaveTaint(ctx, active, seed); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatal("expired worker retained write access", err)
	}
	next, err := b.ClaimRun(ctx, "worker-b", time.Minute)
	if err != nil || next == nil || next.ID != active.ID || next.LeaseEpoch <= active.LeaseEpoch {
		t.Fatal("missing takeover", err)
	}
	if err = a.SaveTaint(ctx, active, seed); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatal("old epoch retained write access", err)
	}
	check := func(s ifc.State) {
		t.Helper()
		if s.Validate() != nil || s.BoundaryNonce != nonce || !s.IsTainted || s.TaintedAtStep != 1 ||
			!slices.Contains(s.TaintSources, "web_search") || !slices.Contains(s.TaintSources, "web_fetch") ||
			!slices.Equal(s.TrustedDomains, []string{"owner.example"}) ||
			!slices.Equal(s.SearchURLHashes, []string{strings.Repeat("d", 64)}) {
			t.Fatal("takeover altered durable IFC evidence")
		}
	}
	check(next.TaintState)
	if result, fresh, err := b.BeginInnerCall(ctx, *next, call); err != nil || fresh || !bytes.Equal(result.Output, output) {
		t.Fatal("recovered inner receipt diverged", err)
	}
	more := seed.Clone()
	more.Seed(nil, []string{"other.example"})
	if err := b.SaveTaint(ctx, *next, more); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("post-taint domain expansion", err)
	}
	other, err := ifc.NewState()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SaveTaint(ctx, *next, other); !errors.Is(err, api.ErrConflict) {
		t.Fatal("nonce substitution", err)
	}
	raw, err := json.Marshal(next)
	if err != nil || bytes.Contains(raw, []byte(nonce)) || bytes.Contains(raw, []byte("owner.example")) || bytes.Contains(raw, []byte("web_search")) {
		t.Fatal("IFC metadata escaped into public run", err)
	}
	// Claimed results must not alias the canonical store's mutable slices.
	next.TaintState.TaintSources[0] = "changed"
	next.TaintState.TrustedDomains[0] = "other.example"
	next.TaintState.SearchURLHashes[0] = strings.Repeat("f", 64)
	done, err := b.CommitRunStep(ctx, *next, contracts.RunStep{Status: contracts.RunCompleted})
	if err != nil {
		t.Fatal(err)
	}
	check(done.TaintState)
}
