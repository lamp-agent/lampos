package storetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func ClaimInnerFixture(t *testing.T, ctx context.Context, db RunRepository) contracts.Run {
	t.Helper()
	owner := api.Scope{TenantID: "journal", UserID: contracts.NewID()}
	_, s, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := db.CreateRun(ctx, contracts.Run{ID: contracts.NewID(), Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := db.ClaimRun(ctx, "worker-a", time.Minute)
	if err != nil || claim == nil || claim.ID != r.ID {
		t.Fatal("initial claim", claim, err)
	}
	return *claim
}

func InnerFixtureCall(index int) contracts.InnerCall {
	return contracts.InnerCall{ModelStep: 1, OuterCallID: "code-1", Index: index, Name: "ledger", Arguments: json.RawMessage(`{"n":9007199254740993}`),
		SideEffectClass: string(api.ExternalMutation), IdempotencyKey: strings.Repeat("a", 64)}
}

func ExerciseInnerJournal(t *testing.T, first, second RunRepository, expire func(string), authorize func(context.Context, contracts.Run, contracts.InnerCall, string) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	claim := ClaimInnerFixture(t, ctx, first)
	c := InnerFixtureCall(1)
	next := InnerFixtureCall(2)
	next.SideEffectClass = string(api.ReadOnly)
	check := func(label string, got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("%s got %v, want %v", label, got, want)
		}
	}
	begin := func(db RunRepository, r contracts.Run, row contracts.InnerCall, fresh bool, want error) contracts.InnerCallResult {
		t.Helper()
		result, got, err := db.BeginInnerCall(ctx, r, row)
		check("begin", err, want)
		if fresh != got {
			t.Fatalf("begin index %d fresh=%t, want %t", row.Index, got, fresh)
		}
		return result
	}
	concurrentBegin := func(r contracts.Run) {
		t.Helper()
		type reply struct {
			fresh bool
			err   error
		}
		ch := make(chan reply, 2)
		for _, db := range []RunRepository{first, second} {
			go func() {
				out, fresh, err := db.BeginInnerCall(ctx, r, c)
				if err == nil && out.Output != nil {
					err = errors.New("unexpected existing receipt")
				}
				ch <- reply{fresh, err}
			}()
		}
		a, b := <-ch, <-ch
		if a.err != nil || b.err != nil || a.fresh == b.fresh {
			t.Fatalf("concurrent dispatch %v %v", a, b)
		}
	}
	check("no intent", first.CompleteInnerCall(ctx, claim, c, json.RawMessage("null"), true), api.ErrConflict)
	begin(first, claim, next, false, api.ErrConflict)
	concurrentBegin(claim)
	if out := begin(first, claim, c, false, nil); out.Output != nil || out.IsError {
		t.Fatal("pending intent has a receipt")
	}
	begin(second, claim, next, false, api.ErrConflict)
	check("early script return", second.CheckInnerCallCount(ctx, claim, 1, c.OuterCallID, 0), api.ErrConflict)
	check("unfinished intent", second.CheckInnerCallCount(ctx, claim, 1, c.OuterCallID, 1), api.ErrConflict)
	check("different script", second.CheckInnerCallCount(ctx, claim, 2, c.OuterCallID, 0), nil)
	check("different outer", second.CheckInnerCallCount(ctx, claim, 1, "code-2", 0), nil)
	for _, change := range []func(*contracts.InnerCall){
		func(v *contracts.InnerCall) { v.Name += "2" },
		func(v *contracts.InnerCall) { v.Arguments = json.RawMessage(`{"n":9007199254740992}`) },
		func(v *contracts.InnerCall) { v.SideEffectClass = string(api.Idempotent) },
		func(v *contracts.InnerCall) { v.IdempotencyKey = strings.Repeat("b", 64) },
	} {
		other := c
		change(&other)
		begin(second, claim, other, false, api.ErrConflict)
		check("mismatched receipt", second.CompleteInnerCall(ctx, claim, other, json.RawMessage("null"), false), api.ErrConflict)
	}
	equivalent := c
	equivalent.Arguments = json.RawMessage(` { "n" : 9007199254740993 } `)
	begin(second, claim, equivalent, false, nil)
	for _, change := range []func(*contracts.Run){
		func(r *contracts.Run) { r.Owner.TenantID = "other" },
		func(r *contracts.Run) { r.Owner.UserID = "other" },
		func(r *contracts.Run) { r.DotID = contracts.NewID() },
		func(r *contracts.Run) { r.SessionID = contracts.NewID() },
		func(r *contracts.Run) { r.ID = contracts.NewID() },
		func(r *contracts.Run) { r.LeaseOwner = "other" },
		func(r *contracts.Run) { r.LeaseEpoch++ },
	} {
		foreign := claim
		change(&foreign)
		begin(second, foreign, c, false, contracts.ErrStaleLeaseFence)
		check("foreign write", second.CompleteInnerCall(ctx, foreign, c, json.RawMessage("null"), false), contracts.ErrStaleLeaseFence)
		check("foreign count", second.CheckInnerCallCount(ctx, foreign, 1, c.OuterCallID, 1), contracts.ErrStaleLeaseFence)
	}
	advanced, err := first.CommitRunStep(ctx, claim, contracts.RunStep{Status: contracts.RunRunning, Checkpoint: json.RawMessage(`{"phase":"TOOL_DISPATCHING"}`)})
	check("advance checkpoint", err, nil)
	begin(first, claim, c, false, api.ErrConflict)
	check("old checkpoint write", first.CompleteInnerCall(ctx, claim, c, json.RawMessage("null"), false), api.ErrConflict)
	expire(advanced.ID)
	begin(first, advanced, c, false, contracts.ErrStaleLeaseFence)
	taken, err := second.ClaimRun(ctx, "worker-b", time.Minute)
	if err != nil || taken == nil || taken.ID != claim.ID || taken.LeaseEpoch <= claim.LeaseEpoch {
		t.Fatal("takeover", taken, err)
	}
	begin(second, *taken, c, false, nil)
	check("old worker receipt", first.CompleteInnerCall(ctx, advanced, c, json.RawMessage("null"), true), contracts.ErrStaleLeaseFence)
	check("new worker signed old dispatch", second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), api.ErrConflict)
	fp := contracts.InnerCallFingerprint(c)
	check("approval wrong proof", authorize(ctx, *taken, c, strings.Repeat("0", 64)), api.ErrConflict)
	check("approval", authorize(ctx, *taken, c, fp), nil)
	check("duplicate pending approval", authorize(ctx, *taken, c, fp), api.ErrConflict)
	changing := c
	changing.Arguments = json.RawMessage(`{"n":2}`)
	begin(second, *taken, changing, false, api.ErrConflict)
	check("unconsumed approval", second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), api.ErrConflict)
	concurrentBegin(*taken)
	check("approved result", second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), nil)
	check("immutable error flag", second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), false), api.ErrConflict)
	check("rearm resolved", authorize(ctx, *taken, c, fp), api.ErrConflict)
	if result := begin(first, *taken, c, false, nil); string(result.Output) != "null" || !result.IsError {
		t.Fatal("lost JSON null error receipt", result)
	}
	begin(second, *taken, next, true, nil)
	check("cannot rearm read-only", authorize(ctx, *taken, next, contracts.InnerCallFingerprint(next)), api.ErrConflict)
	raw := json.RawMessage(" { \"z\": 9007199254740993123123, \"a\": 1e+12 } ")
	want := bytes.Clone(raw)
	check("raw result", second.CompleteInnerCall(ctx, *taken, next, raw, false), nil)
	raw[0] = 'x'
	out := begin(first, *taken, next, false, nil)
	if !bytes.Equal(out.Output, want) || out.IsError {
		t.Fatal("receipt was normalized", out)
	}
	out.Output[0] = 'z'
	check("duplicate receipt", second.CompleteInnerCall(ctx, *taken, next, want, false), nil)
	check("two complete", second.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 2), nil)
	check("omitted complete call", first.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 1), api.ErrConflict)
	third := InnerFixtureCall(3)
	begin(first, *taken, third, true, nil)
	full := json.RawMessage(`"` + strings.Repeat("a", contracts.MaxInnerBytes-2) + `"`)
	check("aggregate receipt bytes", first.CompleteInnerCall(ctx, *taken, third, full, false), api.ErrInvalid)
	check("failed write remains pending", second.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 3), api.ErrConflict)
	check("invalid JSON", first.CompleteInnerCall(ctx, *taken, third, nil, false), api.ErrInvalid)
	check("receipt after rejected writes", first.CompleteInnerCall(ctx, *taken, third, json.RawMessage("1"), false), nil)
}
