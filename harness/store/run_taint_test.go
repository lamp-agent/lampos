package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

func TestMemoryRunTaintTakeover(t *testing.T) {
	m := NewMemory()
	exerciseTaintTakeover(t, m, m, func(r Run) {
		m.mu.Lock()
		defer m.mu.Unlock()
		row := m.runs[r.ID]
		row.LeaseExpiresAt = time.Now().Add(-time.Second)
		m.runs[r.ID] = row
	})
}

func TestPostgresRunTaintTakeover(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseTaintTakeover(t, a, b, func(r Run) {
		for _, patch := range []string{
			`{"boundary_nonce":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`,
			`{"is_tainted":false,"taint_sources":[],"tainted_at_step":0,"search_url_hashes":[]}`,
			`{"tainted_at_step":9}`,
			`{"taint_sources":["web_search"]}`,
			`{"trusted_domains":["owner.example","other.example"]}`,
			`{"search_url_hashes":[]}`,
		} {
			_, err := b.db.ExecContext(t.Context(), "UPDATE agent_runs SET taint_state=taint_state || $1::jsonb WHERE id=$2", patch, r.ID)
			if !errors.Is(pgError(err), api.ErrInvalid) {
				t.Fatal("database accepted invalid provenance transition", patch, err)
			}
		}
		expireCrashTestLease(t, a, r.ID)
	})
	// Scheduler and external IM use direct SQL, including batched admissions.
	// The default must generate a fresh boundary for each individual row.
	rows, err := a.db.QueryContext(t.Context(), `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input,status)
		SELECT gen_random_uuid(),user_id,tenant_subject,dot_id,session_id,mode,'{}','COMPLETED'
		FROM agent_runs CROSS JOIN generate_series(1,2) RETURNING taint_state`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := make(map[string]bool)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var r Run
		if err := r.decodeTaint(raw); err != nil || r.TaintState.IsTainted {
			t.Fatal("invalid SQL admission default", err)
		}
		seen[r.TaintState.BoundaryNonce] = true
	}
	if rows.Err() != nil || len(seen) != 2 {
		t.Fatal("SQL batch reused a boundary", rows.Err())
	}
}

func exerciseTaintTakeover(t *testing.T, a, b runRepository, expire func(Run)) {
	t.Helper()
	ctx := t.Context()
	first := claimInnerFixture(t, ctx, a)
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
	active, err := a.CommitRunStep(ctx, first, RunStep{Status: RunRunning, Checkpoint: json.RawMessage(`{"phase":"TOOL_DISPATCHING"}`)})
	if err != nil || !slices.Equal(active.TaintState.TrustedDomains, []string{"owner.example"}) {
		t.Fatal("checkpoint dropped owner grant", err)
	}
	if err = b.SaveTaint(ctx, first, seed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale checkpoint admitted", err)
	}
	foreign := active
	foreign.Owner.TenantID = "another"
	if err = b.SaveTaint(ctx, foreign, seed); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("wrong tenant changed IFC state", err)
	}
	call := innerFixtureCall(1)
	call.Name, call.SideEffectClass = "web_search", string(api.ReadOnly)
	if _, fresh, err := a.BeginInnerCall(ctx, active, call); err != nil || !fresh {
		t.Fatal("missing dispatch intent", err)
	}
	// Two workers present snapshots from the same step. Both source records
	// must survive even when the updates arrive in reverse order.
	results := make(chan error, 2)
	for i, writer := range []runRepository{a, b} {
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
	expire(active)
	if err = a.SaveTaint(ctx, active, seed); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("expired worker retained write access", err)
	}
	next, err := b.ClaimRun(ctx, "worker-b", time.Minute)
	if err != nil || next == nil || next.ID != active.ID || next.LeaseEpoch <= active.LeaseEpoch {
		t.Fatal("missing takeover", err)
	}
	if err = a.SaveTaint(ctx, active, seed); !errors.Is(err, ErrStaleLeaseFence) {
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
	done, err := b.CommitRunStep(ctx, *next, RunStep{Status: RunCompleted})
	if err != nil {
		t.Fatal(err)
	}
	check(done.TaintState)
}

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
