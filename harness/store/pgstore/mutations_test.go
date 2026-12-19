package pgstore

import (
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestBoundedMutationExpiry(t *testing.T) {
	db, peer := NewPostgres(postgresTestPool(t)), NewPostgres(postgresTestPool(t))
	storetest.ExerciseBoundedMutationExpiry(t, db, peer, func(_ api.Scope, sid string, digest [32]byte) {
		t.Helper()
		_, err := db.db.ExecContext(t.Context(), "UPDATE speculative_mutations SET expires_at_us=1 WHERE session_id=$1 AND operation_hash=$2 AND expires_at_us IS NOT NULL", sid, digest[:])
		if err != nil {
			t.Fatal(err)
		}
	})
}
