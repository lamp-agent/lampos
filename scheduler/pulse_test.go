package scheduler

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/scheduler/rpc"
	"github.com/redis/go-redis/v9"
)

func fixture(t *testing.T) (*sql.DB, pulse.Caller, string) {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for multi-replica scheduling")
	}
	admin, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	// pgvector belongs to the shared test database. A schema-local install
	// would disappear when its fixture closes and hide the type from peers.
	if _, e = admin.Exec("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public"); e != nil {
		_ = admin.Close()
		t.Fatal(e)
	}
	schema := fmt.Sprintf("pulse_ha_%x", time.Now().UnixNano())
	if _, e = admin.Exec("CREATE SCHEMA " + schema); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if _, e := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); e != nil {
			t.Error(e)
		}
		admin.Close()
	})
	if strings.Contains(dsn, "://") {
		u, e := url.Parse(dsn)
		if e != nil {
			t.Fatal(e)
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	db, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	files, e := filepath.Glob("../deploy/postgres/migrations/*.up.sql")
	if e != nil {
		t.Fatal(e)
	}
	for _, n := range files {
		raw, e := os.ReadFile(n)
		if e != nil {
			t.Fatal(e)
		}
		if e = pgpool.ApplyMigration(t.Context(), db, raw); e != nil {
			t.Fatalf("migration %s: %v", filepath.Base(n), e)
		}
	}
	c := pulse.Caller{Owner: api.Scope{TenantID: "native-store", UserID: "alice"}}
	tx, e := db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	_, s, e := store.EnsurePostgresDotTx(t.Context(), tx, c.Owner)
	if e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	return db, c, s.ID
}
func TestThreeReplicasAdmitOneCronAndThawOnce(t *testing.T) {
	ctx := t.Context()
	db, c, sid := fixture(t)
	s := Store{DB: db}
	tr, e := s.Create(ctx, c, pulse.Spec{SessionID: sid, AgentID: "dot-default", Kind: pulse.Cron, Cron: "@hourly", Timezone: "Asia/Singapore", Instruction: "Briefing"})
	if e != nil {
		t.Fatal(e)
	}
	_, e = db.Exec("UPDATE triggers SET next_fire_at=clock_timestamp()-interval '2 seconds' WHERE id=$1", tr.ID)
	if e != nil {
		t.Fatal(e)
	}
	var timer string
	e = db.QueryRow(`INSERT INTO agent_runs(id,tenant_subject,user_id,dot_id,session_id,mode,input,status,wake_at)
 SELECT gen_random_uuid(),u.tenant_subject,u.id,d.id,s.id,'immediate','{}','WAITING_TIMER',clock_timestamp()-interval '1 second' FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id WHERE s.id=$1 RETURNING id`, sid).Scan(&timer)
	if e != nil {
		t.Fatal(e)
	}
	start := make(chan struct{})
	stats := make(chan PulseStats, 3)
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			got, e := (Pulse{DB: db}).Tick(ctx)
			if e != nil {
				t.Error(e)
			}
			stats <- got
		}()
	}
	close(start)
	wg.Wait()
	close(stats)
	var fires, thaws int
	for r := range stats {
		fires += r.Fired
		thaws += r.Thawed
	}
	if fires != 1 || thaws != 1 {
		t.Fatalf("fired=%d thawed=%d", fires, thaws)
	}
	var runs, slots int
	e = db.QueryRow("SELECT (SELECT count(*) FROM agent_runs),(SELECT count(*) FROM trigger_firings)").Scan(&runs, &slots)
	if e != nil || runs != 2 || slots != 1 {
		t.Fatalf("runs=%d slots=%d err=%v", runs, slots, e)
	}
}
func TestSchedulerRequiresTransactionalOutbox(t *testing.T) {
	db, _, _ := fixture(t)
	cache := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { _ = cache.Close() })
	if _, err := Open(t.Context(), db, cache, Settings{}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "ALTER TABLE outbox_events DISABLE TRIGGER bind_outbox_trace"); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(t.Context(), db, cache, Settings{}, nil); err == nil {
		t.Fatal("scheduler started without transactional outbox trace binding")
	}
	if _, err := db.ExecContext(t.Context(), "ALTER TABLE outbox_events ENABLE TRIGGER bind_outbox_trace"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "ALTER TABLE agent_runs DISABLE TRIGGER run_outbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(t.Context(), db, cache, Settings{}, nil); err == nil {
		t.Fatal("scheduler started with transactional outbox capture disabled")
	}
}

func TestRemoteJobRequiresSchedulerWake(t *testing.T) {
	db, caller, sid := fixture(t)
	ctx := t.Context()
	runs := store.NewPostgres(db)
	_, err := runs.CreateRun(ctx, store.Run{Owner: caller.Owner, SessionID: sid, Input: json.RawMessage(`{"text":"fixture"}`)})
	if err != nil {
		t.Fatal(err)
	}
	first, err := runs.ClaimRun(ctx, "worker-a", time.Minute)
	if err != nil || first == nil {
		t.Fatal(first, err)
	}
	wait := store.RunStep{Status: store.RunWaitingRemoteJob, PendingRemoteJobID: "hands-job", WakeAt: time.Unix(1, 0), Checkpoint: json.RawMessage(`{"step":"waiting"}`)}
	if _, err := runs.CommitRunStep(ctx, *first, wait); err != nil {
		t.Fatal(err)
	}
	if taken, err := runs.ClaimRun(ctx, "worker-b", time.Minute); err != nil || taken != nil {
		t.Fatalf("runtime took a parked job without scheduler: %+v %v", taken, err)
	}
	// An asynchronous media job has a separate polling lease and no timer.
	// A future Hands poll also stays parked until its deadline.
	_, err = db.ExecContext(ctx, `INSERT INTO agent_runs(id,tenant_subject,user_id,dot_id,session_id,mode,input,status,pending_remote_job_id,wake_at)
		SELECT gen_random_uuid(),r.tenant_subject,r.user_id,r.dot_id,r.session_id,'immediate','{}','WAITING_REMOTE_JOB',w.job,w.wake_at
		FROM agent_runs r CROSS JOIN (VALUES ('video-job',NULL::timestamptz),('future-hands',now()+interval '1 hour')) w(job,wake_at) WHERE r.id=$1`, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	p := Pulse{DB: db}
	stats, err := p.Tick(ctx)
	if err != nil || stats.Thawed != 1 {
		t.Fatalf("first scheduler tick: %+v %v", stats, err)
	}
	stats, err = p.Tick(ctx)
	if err != nil || stats.Thawed != 0 {
		t.Fatalf("repeat scheduler tick: %+v %v", stats, err)
	}
	resumed, err := runs.ClaimRun(ctx, "worker-b", time.Minute)
	if err != nil || resumed == nil || resumed.ID != first.ID || resumed.PendingRemoteJobID != wait.PendingRemoteJobID ||
		resumed.LeaseEpoch != first.LeaseEpoch+1 || resumed.CrashTakeoverCount != 0 || resumed.CheckpointStep != first.CheckpointStep+1 {
		t.Fatalf("resumed job lost identity, checkpoint or fence: %+v %v", resumed, err)
	}
}

func TestSignedStreamAndRuntimeLeaseRPC(t *testing.T) {
	db, c, sid := fixture(t)
	key := []byte(strings.Repeat("k", 32))
	ctx := t.Context()
	s := Store{DB: db, Keys: func(context.Context, pulse.Caller, string, string) ([]byte, error) { return key, nil }}
	tr, e := s.Create(ctx, c, pulse.Spec{Kind: pulse.EventStream, SessionID: sid, AgentID: "dot-default", Instruction: "watch", HMACSecretRef: "events", CoalesceWindowMS: 200, MaxBatchSize: 10})
	if e != nil {
		t.Fatal(e)
	}
	var body []byte
	sign := func(raw []byte) string {
		m := hmac.New(sha256.New, key)
		m.Write(raw)
		return "sha256=" + hex.EncodeToString(m.Sum(nil))
	}
	for i := range 10 {
		body = []byte(fmt.Sprintf(`{"external_event_id":"e%d","payload":{"number":%d}}`, i, i))
		if _, e = s.Ingest(ctx, c, tr.ID, body, "bad"); !errors.Is(e, api.ErrForbidden) {
			t.Fatal(e)
		}
		if _, e = s.Ingest(ctx, c, tr.ID, body, sign(body)); e != nil {
			t.Fatal(e)
		}
	}
	out, e := (Pulse{DB: db}).Tick(ctx)
	if e != nil || out.Fired != 1 {
		t.Fatalf("pulse %+v %v", out, e)
	}
	rc, e := s.Ingest(ctx, c, tr.ID, body, sign(body))
	if e != nil || !rc.Duplicate {
		t.Fatal(rc, e)
	}
	var n int
	var rid string
	e = db.QueryRow("SELECT id,jsonb_array_length(input->'events') FROM agent_runs WHERE origin='PROACTIVE_EVENT_BATCH'").Scan(&rid, &n)
	if e != nil || n != 10 {
		t.Fatal(n, e)
	}
	_, e = db.Exec("UPDATE agent_runs SET status='RUNNING',lease_owner='fixture',lease_epoch=1,lease_expires_at=clock_timestamp()+interval '3 minutes',checkpoint='{\"agent_version\":1}',run_overrides='{\"max_steps\":2}' WHERE id=$1", rid)
	if e != nil {
		t.Fatal(e)
	}
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	jwks, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{"kty": "OKP", "crv": "Ed25519", "kid": "runtime", "x": base64.RawURLEncoding.EncodeToString(pub), "iss": "spiffe://lamp/svc/runtime"}}})
	auth, e := identity.NewAuthority(identity.Runtime, "runtime", priv, jwks)
	if e != nil {
		t.Fatal(e)
	}
	verifier, e := identity.NewWorkloadVerifier(identity.Scheduler, jwks)
	if e != nil {
		t.Fatal(e)
	}
	server := httptest.NewServer((&Host{}).Handler(rpc.NewHandler(&s, verifier)))
	defer server.Close()
	cl, e := client.New(server.URL, func() (string, error) { return auth.MintWorkload(identity.Scheduler) }, telemetry.Transport(nil))
	if e != nil {
		t.Fatal(e)
	}
	c.Fence = &pulse.LeaseFence{RunID: rid, SessionID: sid, AgentID: "dot-default", AgentVersion: 1, Epoch: 1}
	when := time.Now().Add(time.Hour)
	spec := pulse.Spec{Kind: pulse.OneShot, SessionID: sid, AgentID: "dot-default", Instruction: "remind", FireAt: &when, OperationID: "op1"}
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	reminder, e := cl.Create(telemetry.Restore(ctx, incoming, "lamp=test"), c, spec)
	if e != nil {
		t.Fatal(e)
	}
	again, e := cl.Create(ctx, c, spec)
	if e != nil || reminder.ID != again.ID {
		t.Fatal(again, e)
	}
	var parent, state string
	e = db.QueryRow("SELECT trace_parent,trace_state FROM triggers WHERE id=$1", reminder.ID).Scan(&parent, &state)
	if e != nil || parent != incoming || state != "lamp=test" {
		t.Fatal("retry lost the scheduler RPC admission context", e)
	}
	list, e := cl.List(ctx, c, pulse.Filter{SessionID: sid, AgentID: "dot-default", Kind: pulse.OneShot})
	if e != nil || len(list) != 1 {
		t.Fatal(list, e)
	}
	c.Fence.Epoch++
	if e = cl.Cancel(ctx, c, reminder.ID, 1); !errors.Is(e, api.ErrForbidden) {
		t.Fatal(e)
	}
	c.Fence.Epoch--
	if e = cl.Cancel(ctx, c, reminder.ID, 1); e != nil {
		t.Fatal(e)
	}
}
func TestLocalCronCalendar(t *testing.T) {
	c, e := schedule(pulse.Spec{Cron: "30 2 * * *", Timezone: "America/New_York"})
	if e != nil {
		t.Fatal(e)
	}
	before := time.Date(2025, 3, 9, 6, 0, 0, 0, time.UTC)
	want := time.Date(2025, 3, 10, 6, 30, 0, 0, time.UTC)
	if got := c.Next(before); !got.Equal(want) {
		t.Fatalf("spring gap: got %s, want %s", got, want)
	}
}
