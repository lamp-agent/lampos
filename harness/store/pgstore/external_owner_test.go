package pgstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func externalOwnerFixture(t *testing.T, p *Postgres) contracts.ExternalMessage {
	t.Helper()
	if _, err := p.db.ExecContext(t.Context(), `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,data_region)
        VALUES('desk','Desk',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE','east')`); err != nil {
		t.Fatal(err)
	}
	return contracts.ExternalMessage{
		Owner: api.Scope{TenantID: "app.desk", UserID: "owner"}, AppID: "desk", AgentID: api.DefaultAgentID,
		UpsertSession: true, ExternalSessionKey: "room", ExternalMessageID: "request", Text: "Hello",
		Participant:  api.Participant{ActorID: "reader", DisplayName: "Reader", ActorType: "HUMAN"},
		DeliveryMode: contracts.TriggerRun,
	}
}

func TestExternalOwnerConcurrentBootstrapAndWarmRoom(t *testing.T) {
	db, other := isolatedDispatchPools(t)
	q := externalOwnerFixture(t, db)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var dots [4]harness.Dot
	var failures [4]error
	var wg sync.WaitGroup
	for i := range dots {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dots[i], failures[i] = db.EnsureExternalDot(ctx, q.Owner)
		}()
	}
	wg.Wait()
	for i, dot := range dots {
		if failures[i] != nil || dot != dots[0] || dot.ID == "" || dot.Owner != q.Owner {
			t.Fatalf("concurrent owner %d: %+v, %v", i, dot, failures[i])
		}
	}
	var complete int
	if err := db.db.QueryRowContext(ctx, `SELECT count(*) FROM users u JOIN dots d ON d.user_id=u.id
        JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id='dot-default' AND b.enabled
        JOIN sessions s ON s.id=b.primary_session_id AND s.dot_id=d.id AND s.kind='PRIMARY_DOT'
        WHERE d.id=$1 AND u.data_region='east'`, dots[0].ID).Scan(&complete); err != nil || complete != 1 {
		t.Fatalf("incomplete owner: %d, %v", complete, err)
	}

	// A different room can already hold compatible owner and binding locks.
	// Neither the bootstrap advisory lock nor FOR UPDATE should be needed.
	block, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback()
	if _, err := block.ExecContext(ctx, `SELECT lamp_check_erased_subject(u.tenant_id,u.subject)
        FROM users u JOIN dots d ON d.user_id=u.id
        JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id='dot-default'
        WHERE d.id=$1 FOR SHARE OF u,b`, dots[0].ID); err != nil {
		t.Fatal(err)
	}
	warm, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if got, err := other.EnsureExternalDot(warm, q.Owner); err != nil || got != dots[0] {
		t.Fatalf("warm lookup blocked: %v", err)
	}
	admitted, err := other.Ingress(warm, q)
	if err != nil || admitted.RunID == "" {
		t.Fatalf("warm admission blocked: %v", err)
	}
	if replay, err := other.Ingress(warm, q); err != nil || !replay.Duplicate || replay.RunID != admitted.RunID {
		t.Fatalf("lost warm-room idempotency: %v", err)
	}
}

func TestExternalOwnerHintCannotAuthorizeAdmission(t *testing.T) {
	db, other := isolatedDispatchPools(t)
	q := externalOwnerFixture(t, db)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dot, err := db.EnsureExternalDot(ctx, q.Owner)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	rejected := func(want error) {
		t.Helper()
		if _, err := other.Ingress(ctx, q); !errors.Is(err, want) {
			t.Fatalf("admission returned %v, want %v", err, want)
		}
		var rooms int
		if err := db.db.QueryRowContext(ctx, "SELECT count(*) FROM sessions WHERE app_id=$1", q.AppID).Scan(&rooms); err != nil || rooms != 0 {
			t.Fatalf("revoked room persisted: %d, %v", rooms, err)
		}
	}
	exec("UPDATE tenant_apps SET allowed_agent_ids='[]' WHERE id='desk'")
	rejected(api.ErrForbidden)
	exec(`UPDATE tenant_apps SET allowed_agent_ids='["dot-default"]',data_region='west' WHERE id='desk'`)
	rejected(api.ErrConflict)
	if _, err := db.EnsureExternalDot(ctx, q.Owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("region mismatch: %v", err)
	}
	exec("UPDATE tenant_apps SET data_region='east' WHERE id='desk'")
	const binding = `UPDATE user_agent_bindings SET enabled=$1 WHERE user_id=(SELECT user_id FROM dots WHERE id=$2) AND agent_id='dot-default'`
	exec(binding, false, dot.ID)
	rejected(api.ErrUnauthorizedForAgent)
	if _, err := db.EnsureExternalDot(ctx, q.Owner); err == nil {
		t.Fatal("disabled binding bootstrapped")
	}
	exec(binding, true, dot.ID)
	// A retained erasure digest also fences a restored pre-erasure identity.
	exec(`INSERT INTO erasure_jobs(owner_hash,step,completed_at,receipt)
        SELECT sha256(tenant_id||convert_to(subject,'UTF8')),5,now(),'receipt'
        FROM users WHERE id=(SELECT user_id FROM dots WHERE id=$1)`, dot.ID)
	if _, err := db.EnsureExternalDot(ctx, q.Owner); err == nil {
		t.Fatal("erasure digest ignored")
	}
	rejected(api.ErrInvalid)
}

func TestExternalOwnerConcurrentBindingRevocation(t *testing.T) {
	db, other := isolatedDispatchPools(t)
	q := externalOwnerFixture(t, db)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dot, err := db.EnsureExternalDot(ctx, q.Owner)
	if err != nil {
		t.Fatal(err)
	}
	change, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer change.Rollback()
	if _, err := change.ExecContext(ctx, `UPDATE user_agent_bindings SET enabled=false
		WHERE user_id=(SELECT user_id FROM dots WHERE id=$1) AND agent_id='dot-default'`, dot.ID); err != nil {
		t.Fatal(err)
	}
	// A read can see the last committed binding while a revoke is in flight.
	// The admission must then wait on that binding and reject the new room.
	if hint, err := other.EnsureExternalDot(ctx, q.Owner); err != nil || hint != dot {
		t.Fatalf("preflight did not see the committed owner: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := other.Ingress(ctx, q)
		done <- err
	}()
	for {
		var waiting bool
		if err := change.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks
			WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("ingress bypassed the uncommitted revocation: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := change.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("revoked binding: %v", err)
	}
	var rooms int
	if err := db.db.QueryRowContext(ctx, "SELECT count(*) FROM sessions WHERE app_id=$1", q.AppID).Scan(&rooms); err != nil || rooms != 0 {
		t.Fatalf("revoked room persisted: %d, %v", rooms, err)
	}
}
