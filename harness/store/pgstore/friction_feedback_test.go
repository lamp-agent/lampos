package pgstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestNegativeFeedback(t *testing.T) {
	db, peer := isolatedDispatchPools(t)
	if _, err := db.db.ExecContext(t.Context(), `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
			VALUES('feedback-im','IM',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE')`); err != nil {
		t.Fatal(err)
	}

	storetest.ExerciseNegativeFeedback(t, db, peer, func(r contracts.Run, ev contracts.RunEvent) {
		t.Helper()
		tx, err := db.db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := pgRunEvent(t.Context(), tx, r, ev); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	})
}
