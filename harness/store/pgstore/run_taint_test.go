package pgstore

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/harness/store/internal/storetest"
)

func TestPostgresRunTaintTakeover(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	storetest.ExerciseTaintTakeover(t, a, b, func(id string) {
		for _, patch := range []string{
			`{"boundary_nonce":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`,
			`{"is_tainted":false,"taint_sources":[],"tainted_at_step":0,"search_url_hashes":[]}`,
			`{"tainted_at_step":9}`,
			`{"taint_sources":["web_search"]}`,
			`{"trusted_domains":["owner.example","other.example"]}`,
			`{"search_url_hashes":[]}`,
		} {
			_, err := b.db.ExecContext(t.Context(), "UPDATE agent_runs SET taint_state=taint_state || $1::jsonb WHERE id=$2", patch, id)
			if !errors.Is(pgError(err), api.ErrInvalid) {
				t.Fatal("database accepted invalid provenance transition", patch, err)
			}
		}
		expireCrashTestLease(t, a, id)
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
		var r contracts.Run
		if err := r.DecodeTaint(raw); err != nil || r.TaintState.IsTainted {
			t.Fatal("invalid SQL admission default", err)
		}
		seen[r.TaintState.BoundaryNonce] = true
	}
	if rows.Err() != nil || len(seen) != 2 {
		t.Fatal("SQL batch reused a boundary", rows.Err())
	}
}
