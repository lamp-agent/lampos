package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestPostgresInnerJournal(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	storetest.ExerciseInnerJournal(t, a, b, func(id string) {
		expireCrashTestLease(t, a, id)
	}, func(ctx context.Context, run contracts.Run, c contracts.InnerCall, fp string) error {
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
	})
}

// The initial row lock snapshots the deadline using the real PostgreSQL clock.
// Only after the INSERT reaches its trigger does the transaction search the
// isolated test schema before pg_catalog for its final clock_timestamp() call.
func TestPostgresInnerJournalExpiryDuringWrite(t *testing.T) {
	a, _ := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := storetest.ClaimInnerFixture(t, ctx, a)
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
	_, fresh, err := a.BeginInnerCall(ctx, r, storetest.InnerFixtureCall(1))
	if fresh || !errors.Is(err, contracts.ErrStaleLeaseFence) {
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
