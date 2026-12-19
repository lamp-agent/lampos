package pgstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestMediaJobAtomicParkingFencingAndWake(t *testing.T) {
	db, peer := isolatedDispatchPools(t)
	storetest.ExerciseMediaFences(t, db, peer, func(stale contracts.MediaJob) {
		t.Helper()
		res, err := db.db.ExecContext(t.Context(), `UPDATE pending_media_jobs SET poll_until='-infinity',next_poll_at='-infinity' WHERE operation_key=$1 AND poll_token=$2`, stale.Operation, stale.PollToken)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("expired %d media leases: %v", n, err)
		}
	})
}
