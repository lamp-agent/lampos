package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type memoFixture struct {
	first, second runRepository
	expire        func(Run)
	authorize     func(context.Context, Run, InnerCall, string) error
}

func TestMemoryInnerJournal(t *testing.T) {
	db := NewMemory()
	exerciseInnerJournal(t, memoFixture{db, db, func(claim Run) {
		db.mu.Lock()
		defer db.mu.Unlock()
		row := db.runs[claim.ID]
		row.LeaseExpiresAt = time.Now().Add(-time.Second)
		db.runs[row.ID] = row
	}, func(ctx context.Context, run Run, c InnerCall, fp string) error {
		db.mu.Lock()
		defer db.mu.Unlock()
		return db.rearmInnerCallLocked(run.ID, c.ModelStep, c.OuterCallID, c.Index, fp)
	}})
}

func TestPostgresInnerJournal(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseInnerJournal(t, memoFixture{a, b, func(run Run) {
		expireCrashTestLease(t, a, run.ID)
	}, func(ctx context.Context, run Run, c InnerCall, fp string) error {
		tx, err := a.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := pgReadRun(ctx, tx, run.Owner, run.ID, true); err != nil {
			return err
		}
		if err := pgRearmInnerCall(ctx, tx, run.ID, c.ModelStep, c.OuterCallID, c.Index, fp); err != nil {
			return err
		}
		return tx.Commit()
	}})
}

func claimInnerFixture(t *testing.T, ctx context.Context, db runRepository) Run {
	t.Helper()
	owner := api.Scope{TenantID: "journal", UserID: newID()}
	_, s, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := db.CreateRun(ctx, Run{ID: newID(), Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := db.ClaimRun(ctx, "worker-a", time.Minute)
	if err != nil || claim == nil || claim.ID != r.ID {
		t.Fatal("initial claim", claim, err)
	}
	return *claim
}

func innerFixtureCall(index int) InnerCall {
	return InnerCall{ModelStep: 1, OuterCallID: "code-1", Index: index, Name: "ledger", Arguments: json.RawMessage(`{"n":9007199254740993}`),
		SideEffectClass: string(api.ExternalMutation), IdempotencyKey: strings.Repeat("a", 64)}
}

func TestInnerJournalInvalidIdentity(t *testing.T) {
	for _, change := range []func(*InnerCall){
		func(c *InnerCall) { c.ModelStep = 0 },
		func(c *InnerCall) { c.OuterCallID = " " },
		func(c *InnerCall) { c.Index = 0 },
		func(c *InnerCall) { c.Index = maxInnerCalls + 1 },
		func(c *InnerCall) { c.Name = "" },
		func(c *InnerCall) { c.Arguments = json.RawMessage("[]") },
		func(c *InnerCall) { c.Arguments = nil },
		func(c *InnerCall) { c.SideEffectClass = "UNKNOWN" },
		func(c *InnerCall) { c.IdempotencyKey = strings.Repeat("A", 64) },
	} {
		call := innerFixtureCall(1)
		change(&call)
		if fp := InnerCallFingerprint(call); fp != "" {
			t.Fatal("invalid identity received an approval fingerprint")
		}
	}
}

func exerciseInnerJournal(t *testing.T, f memoFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	claim := claimInnerFixture(t, ctx, f.first)
	c := innerFixtureCall(1)
	next := innerFixtureCall(2)
	next.SideEffectClass = string(api.ReadOnly)
	check := func(label string, got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("%s got %v, want %v", label, got, want)
		}
	}
	begin := func(db runRepository, r Run, row InnerCall, fresh bool, want error) InnerCallResult {
		t.Helper()
		result, got, err := db.BeginInnerCall(ctx, r, row)
		check("begin", err, want)
		if fresh != got {
			t.Fatalf("begin index %d fresh=%t, want %t", row.Index, got, fresh)
		}
		return result
	}
	concurrentBegin := func(r Run) {
		t.Helper()
		type reply struct {
			fresh bool
			err   error
		}
		ch := make(chan reply, 2)
		for _, db := range []runRepository{f.first, f.second} {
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
	check("no intent", f.first.CompleteInnerCall(ctx, claim, c, json.RawMessage("null"), true), api.ErrConflict)
	begin(f.first, claim, next, false, api.ErrConflict)
	concurrentBegin(claim)
	if out := begin(f.first, claim, c, false, nil); out.Output != nil || out.IsError {
		t.Fatal("pending intent has a receipt")
	}
	begin(f.second, claim, next, false, api.ErrConflict)
	check("early script return", f.second.CheckInnerCallCount(ctx, claim, 1, c.OuterCallID, 0), api.ErrConflict)
	check("unfinished intent", f.second.CheckInnerCallCount(ctx, claim, 1, c.OuterCallID, 1), api.ErrConflict)
	check("different script", f.second.CheckInnerCallCount(ctx, claim, 2, c.OuterCallID, 0), nil)
	check("different outer", f.second.CheckInnerCallCount(ctx, claim, 1, "code-2", 0), nil)
	for _, change := range []func(*InnerCall){
		func(v *InnerCall) { v.Name += "2" },
		func(v *InnerCall) { v.Arguments = json.RawMessage(`{"n":9007199254740992}`) },
		func(v *InnerCall) { v.SideEffectClass = string(api.Idempotent) },
		func(v *InnerCall) { v.IdempotencyKey = strings.Repeat("b", 64) },
	} {
		other := c
		change(&other)
		begin(f.second, claim, other, false, api.ErrConflict)
		check("mismatched receipt", f.second.CompleteInnerCall(ctx, claim, other, json.RawMessage("null"), false), api.ErrConflict)
	}
	equivalent := c
	equivalent.Arguments = json.RawMessage(` { "n" : 9007199254740993 } `)
	begin(f.second, claim, equivalent, false, nil)
	for _, change := range []func(*Run){
		func(r *Run) { r.Owner.TenantID = "other" },
		func(r *Run) { r.Owner.UserID = "other" },
		func(r *Run) { r.DotID = newID() },
		func(r *Run) { r.SessionID = newID() },
		func(r *Run) { r.ID = newID() },
		func(r *Run) { r.LeaseOwner = "other" },
		func(r *Run) { r.LeaseEpoch++ },
	} {
		foreign := claim
		change(&foreign)
		begin(f.second, foreign, c, false, ErrStaleLeaseFence)
		check("foreign write", f.second.CompleteInnerCall(ctx, foreign, c, json.RawMessage("null"), false), ErrStaleLeaseFence)
		check("foreign count", f.second.CheckInnerCallCount(ctx, foreign, 1, c.OuterCallID, 1), ErrStaleLeaseFence)
	}
	advanced, err := f.first.CommitRunStep(ctx, claim, RunStep{Status: RunRunning, Checkpoint: json.RawMessage(`{"phase":"TOOL_DISPATCHING"}`)})
	check("advance checkpoint", err, nil)
	begin(f.first, claim, c, false, api.ErrConflict)
	check("old checkpoint write", f.first.CompleteInnerCall(ctx, claim, c, json.RawMessage("null"), false), api.ErrConflict)
	f.expire(advanced)
	begin(f.first, advanced, c, false, ErrStaleLeaseFence)
	taken, err := f.second.ClaimRun(ctx, "worker-b", time.Minute)
	if err != nil || taken == nil || taken.ID != claim.ID || taken.LeaseEpoch <= claim.LeaseEpoch {
		t.Fatal("takeover", taken, err)
	}
	begin(f.second, *taken, c, false, nil)
	check("old worker receipt", f.first.CompleteInnerCall(ctx, advanced, c, json.RawMessage("null"), true), ErrStaleLeaseFence)
	check("new worker signed old dispatch", f.second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), api.ErrConflict)
	fp := InnerCallFingerprint(c)
	check("approval wrong proof", f.authorize(ctx, *taken, c, strings.Repeat("0", 64)), api.ErrConflict)
	check("approval", f.authorize(ctx, *taken, c, fp), nil)
	check("duplicate pending approval", f.authorize(ctx, *taken, c, fp), api.ErrConflict)
	changing := c
	changing.Arguments = json.RawMessage(`{"n":2}`)
	begin(f.second, *taken, changing, false, api.ErrConflict)
	check("unconsumed approval", f.second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), api.ErrConflict)
	concurrentBegin(*taken)
	check("approved result", f.second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), true), nil)
	check("immutable error flag", f.second.CompleteInnerCall(ctx, *taken, c, json.RawMessage("null"), false), api.ErrConflict)
	check("rearm resolved", f.authorize(ctx, *taken, c, fp), api.ErrConflict)
	if result := begin(f.first, *taken, c, false, nil); string(result.Output) != "null" || !result.IsError {
		t.Fatal("lost JSON null error receipt", result)
	}
	begin(f.second, *taken, next, true, nil)
	check("cannot rearm read-only", f.authorize(ctx, *taken, next, InnerCallFingerprint(next)), api.ErrConflict)
	raw := json.RawMessage(" { \"z\": 9007199254740993123123, \"a\": 1e+12 } ")
	want := bytes.Clone(raw)
	check("raw result", f.second.CompleteInnerCall(ctx, *taken, next, raw, false), nil)
	raw[0] = 'x'
	out := begin(f.first, *taken, next, false, nil)
	if !bytes.Equal(out.Output, want) || out.IsError {
		t.Fatal("receipt was normalized", out)
	}
	out.Output[0] = 'z'
	check("duplicate receipt", f.second.CompleteInnerCall(ctx, *taken, next, want, false), nil)
	check("two complete", f.second.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 2), nil)
	check("omitted complete call", f.first.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 1), api.ErrConflict)
	third := innerFixtureCall(3)
	begin(f.first, *taken, third, true, nil)
	full := json.RawMessage(`"` + strings.Repeat("a", maxInnerBytes-2) + `"`)
	check("aggregate receipt bytes", f.first.CompleteInnerCall(ctx, *taken, third, full, false), api.ErrInvalid)
	check("failed write remains pending", f.second.CheckInnerCallCount(ctx, *taken, 1, c.OuterCallID, 3), api.ErrConflict)
	check("invalid JSON", f.first.CompleteInnerCall(ctx, *taken, third, nil, false), api.ErrInvalid)
	check("receipt after rejected writes", f.first.CompleteInnerCall(ctx, *taken, third, json.RawMessage("1"), false), nil)
}

// The initial row lock snapshots the deadline using the real PostgreSQL clock.
// Only after the INSERT reaches its trigger does the transaction search the
// isolated test schema before pg_catalog for its final clock_timestamp() call.
func TestPostgresInnerJournalExpiryDuringWrite(t *testing.T) {
	a, _ := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := claimInnerFixture(t, ctx, a)
	_, err := a.db.ExecContext(ctx, `
		CREATE SEQUENCE inner_write_attempts;
		CREATE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$ SELECT 'infinity'::timestamptz $$;
		CREATE FUNCTION expire_inner_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			UPDATE agent_runs SET lease_expires_at='-infinity' WHERE id=NEW.run_id AND lease_epoch=NEW.dispatch_epoch;
			IF NOT FOUND THEN RAISE EXCEPTION 'missing test lease'; END IF;
			PERFORM nextval('inner_write_attempts');
			PERFORM set_config('search_path', format('%I, pg_catalog', TG_TABLE_SCHEMA), true);
			RETURN NEW;
		END $$;
		CREATE TRIGGER expire_inner BEFORE INSERT ON run_inner_calls FOR EACH ROW EXECUTE FUNCTION expire_inner_write()`)
	if err != nil {
		t.Fatal(err)
	}
	_, fresh, err := a.BeginInnerCall(ctx, r, innerFixtureCall(1))
	if fresh || !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("late insert committed", fresh, err)
	}
	var ignored int
	err = a.db.QueryRowContext(ctx, "SELECT 1 FROM run_inner_calls WHERE run_id=$1", r.ID).Scan(&ignored)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("rolled back intent visible", err)
	}
	// Sequence increments survive a rollback, so an admission-time rejection
	// cannot accidentally satisfy the stale-fence and empty-journal assertions.
	var triggered bool
	if err := a.db.QueryRowContext(ctx, "SELECT is_called FROM inner_write_attempts").Scan(&triggered); err != nil || !triggered {
		t.Fatal("journal insert never reached the trigger", err)
	}
	if err := a.CheckRunLease(ctx, r); err != nil {
		t.Fatal("lease expiry was not rolled back", err)
	}
}
