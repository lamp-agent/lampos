package pgstore

import (
	"testing"

	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestTraceTreeRequiresOriginalParticipantOnEveryNode(t *testing.T) {
	d, _ := isolatedDispatchPools(t)
	if _, err := d.db.ExecContext(t.Context(), `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
 VALUES('trace-im','IM',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE')`); err != nil {
		t.Fatal(err)
	}

	storetest.ExerciseTraceTreeParticipants(t, d, func(id string) {
		t.Helper()
		if _, err := d.db.ExecContext(t.Context(), "UPDATE agent_runs SET status='QUARANTINED_POISON_PILL' WHERE id=$1", id); err != nil {
			t.Fatal(err)
		}
	})
}
