package store

import (
	"context"
	"errors"
	"github.com/lamp-agent/lampos/api/traffic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/compliance"
)

func TestPostgresDrillIsolationAndExpiry(t *testing.T) {
	repo, _ := isolatedDispatchPools(t)
	db := repo.db
	ctx := t.Context()
	const drill = "drill_retention"
	live := api.Scope{TenantID: "customer", UserID: "owner"}
	shadow := api.Scope{TenantID: drill, UserID: "drill_owner"}
	other := api.Scope{TenantID: "drill_other", UserID: "drill_owner"}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err == nil {
			t.Fatal("accepted foreign or mutable drill provenance", q)
		}
	}
	count := func(want int, q string, args ...any) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, q, args...).Scan(&got); err != nil || got != want {
			t.Fatalf("count=%d, want %d: %s: %v", got, want, q, err)
		}
	}
	exec(`INSERT INTO drill_compartments(drill_id,created_at) VALUES($1,clock_timestamp()-interval '2 days')`, drill)
	bootstrap := func(owner api.Scope) string {
		t.Helper()
		_, s, err := repo.EnsureDot(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		return s.ID
	}
	liveSession, shadowSession, otherSession := bootstrap(live), bootstrap(shadow), bootstrap(other)
	if _, _, err := repo.EnsureDot(ctx, api.Scope{TenantID: drill, UserID: live.UserID}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("mixed namespace error: %v", err)
	}
	count(1, `SELECT count(*) FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id WHERE s.id=$1 AND s.drill_id=$2 AND s.traffic_class='DRILL_SHADOW' AND u.is_synthetic`, shadowSession, drill)
	reject(`UPDATE sessions SET traffic_class='LIVE' WHERE id=$1`, shadowSession)
	reject(`UPDATE users SET subject='drill_alternate' WHERE drill_id=$1`, drill)
	reject(`UPDATE sessions SET drill_id=$1 WHERE id=$2`, drill, otherSession)
	const call = `INSERT INTO drill_intercepted_calls(drill_id,tenant_id,user_id,session_id,operation_id,tool_name,args,result)
		VALUES($1,$2,$3,$4,'operation','send','{}','{}')`
	exec(call, drill, shadow.TenantID, shadow.UserID, shadowSession)
	reject(call, drill, shadow.TenantID, shadow.UserID, liveSession)
	reject(call, drill, shadow.TenantID, shadow.UserID, otherSession)
	reject(`UPDATE drill_intercepted_calls SET args='{"changed":true}'`)
	var liveRun, shadowRun string
	insert := `INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input)
	SELECT gen_random_uuid(),u.id,u.tenant_subject,d.id,s.id,'immediate','{}' FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id WHERE s.id=$1 RETURNING id`
	if err := db.QueryRowContext(ctx, insert, liveSession).Scan(&liveRun); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, insert, shadowSession).Scan(&shadowRun); err != nil {
		t.Fatal(err)
	}
	reject(`INSERT INTO agent_run_edges(child_run_id,parent_run_id) VALUES($1,$2)`, shadowRun, liveRun)
	reject(`INSERT INTO agent_run_edges(child_run_id,parent_run_id) VALUES($1,$2)`, liveRun, shadowRun)
	// User rewind evidence can have no run. The source session still
	// establishes its compartment before any offline miner gets the row.
	exec(`INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,kind)
		SELECT 'shadow-rewind',d.user_id,s.agent_id,1,s.id,'USER_REWIND' FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=$1`, shadowSession)
	count(0, `SELECT count(*) FROM friction_signals WHERE id='shadow-rewind'`)
	if found, err := compliance.AdmitExpiredDrillOwner(ctx, db, 24*time.Hour); err != nil || !found {
		t.Fatalf("retire: found=%t error=%v", found, err)
	}
	count(1, `SELECT count(*) FROM erasure_jobs WHERE tenant_id=$1 AND subject=$2`, shadow.TenantID, shadow.UserID)
	if found, err := compliance.AdmitExpiredDrillOwner(ctx, db, 24*time.Hour); err != nil || found {
		t.Fatalf("duplicate erasure: found=%t error=%v", found, err)
	}
	if _, _, err := repo.EnsureDot(ctx, api.Scope{TenantID: drill, UserID: "drill_late"}); err == nil {
		t.Fatal("retired namespace reopened")
	}
	reject(`UPDATE drill_compartments SET retired=false WHERE drill_id=$1`, drill)
	// The production coordinator only enters SQL after all remote planes have
	// acknowledged. Put this isolated job at that exact fence and run its SQL.
	exec(`UPDATE erasure_jobs SET step=3,epoch=1,claim_until=clock_timestamp()+interval '1 minute' WHERE tenant_id=$1 AND subject=$2`, shadow.TenantID, shadow.UserID)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = compliance.PurgeSQL(ctx, tx, shadow); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	count(0, `SELECT count(*) FROM drill_intercepted_calls`)
	count(0, `SELECT count(*) FROM users WHERE drill_id=$1`, drill)
	for _, sid := range []string{liveSession, otherSession} {
		count(1, `SELECT count(*) FROM sessions WHERE id=$1`, sid)
	}
}

func TestDrillWorkerOnlyClaimsItsOwner(t *testing.T) {
	type repo interface {
		Repository
		RunStore
	}
	check := func(t *testing.T, db repo) {
		t.Helper()
		root := t.Context()
		owners := []api.Scope{
			{TenantID: "drill_a", UserID: "drill_one"},
			{TenantID: "drill_a", UserID: "drill_two"},
			{TenantID: "drill_b", UserID: "drill_one"},
			{TenantID: "customer", UserID: "owner"},
		}
		contexts := make([]context.Context, len(owners))
		runs := make([]Run, len(owners))
		for i, owner := range owners {
			c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
			if err != nil {
				t.Fatal(err)
			}
			ctx := root
			if c.Class == traffic.DrillShadow {
				ctx, err = traffic.WithContext(root, c)
				if err != nil {
					t.Fatal(err)
				}
			}
			_, s, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			raw := Run{Owner: owner, SessionID: s.ID, Input: []byte(`{}`)}
			if c.Class == traffic.DrillShadow {
				if _, err = db.CreateRun(root, raw); !errors.Is(err, api.ErrForbidden) {
					t.Fatalf("unbound admission: %v", err)
				}
			}
			runs[i], err = db.CreateRun(ctx, raw)
			if err != nil {
				t.Fatal(err)
			}
			contexts[i] = ctx
		}
		// Claim in reverse creation order. A global first-row claim would
		// steal somebody else's job on all but the last iteration.
		for i := len(runs) - 1; i >= 0; i-- {
			r, err := db.ClaimRun(contexts[i], "worker", time.Minute)
			if err != nil || r == nil || r.ID != runs[i].ID {
				t.Fatalf("owner %d claim: %v %v", i, r, err)
			}
			wrong := contexts[(i+1)%len(runs)]
			if err = db.RenewRunLease(wrong, *r, time.Minute); !errors.Is(err, ErrStaleLeaseFence) {
				t.Fatalf("foreign renewal: %v", err)
			}
			if err = db.ReleaseRunLease(wrong, *r); !errors.Is(err, ErrStaleLeaseFence) {
				t.Fatalf("foreign release: %v", err)
			}
			if err = db.RenewRunLease(contexts[i], *r, time.Minute); err != nil {
				t.Fatal(err)
			}
			if extra, err := db.ClaimRun(contexts[i], "worker", time.Minute); err != nil || extra != nil {
				t.Fatalf("foreign second claim: %v %v", extra, err)
			}
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { db, _ := isolatedDispatchPools(t); check(t, db) })
}
