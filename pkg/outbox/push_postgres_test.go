package outbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	_ "github.com/lib/pq"
)

func pushDatabase(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise transactional push delivery")
	}
	ctx := t.Context()
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("open test PostgreSQL")
	}
	t.Cleanup(func() { admin.Close() })
	schema := "lamp_push_" + strings.ToLower(rand.Text())
	if _, err = admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("invalid PostgreSQL URL")
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("open scoped test PostgreSQL")
	}
	t.Cleanup(func() { db.Close() })
	var current string
	if err = db.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current); err != nil || current != schema {
		t.Fatal("expected a private test schema", err)
	}
	files, err := filepath.Glob("../../deploy/postgres/migrations/*.up.sql")
	if err != nil || len(files) == 0 {
		t.Fatal("missing migrations", err)
	}
	for _, f := range files {
		q, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = pgpool.ApplyMigration(ctx, db, q); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}
	return db
}

func pushTaskFixture(t *testing.T, db *sql.DB, business bool) PushTask {
	t.Helper()
	var app string
	if business {
		app = "portal"
	}
	return ownedPushTask(t, db, app, "owner")
}

func ownedPushTask(t *testing.T, db *sql.DB, app, owner string) PushTask {
	t.Helper()
	business := app != ""
	tenant, actor, kind, room := "personal", "", "", ""
	if business {
		tenant, actor, kind, room = "app."+app, "alex", "HUMAN", "room"
	}
	r := PushTask{ScopeKey: strings.Repeat("a", 64), TaskID: "external-task"}
	if business {
		r.ScopeKey = strings.Repeat("b", 64)
	}
	err := db.QueryRowContext(t.Context(), `
		WITH u AS (INSERT INTO users(tenant_id,subject,tenant_subject)
		   VALUES(sha256(convert_to($1,'UTF8')),$4,convert_to($1,'UTF8')) RETURNING id),
		d AS (INSERT INTO dots(user_id) SELECT id FROM u RETURNING id)
		INSERT INTO sessions(dot_id,agent_id,kind,app_id,external_session_key) SELECT id,'dot-default','TASK_SUBSESSION',NULLIF($2,''),NULLIF($3,'') FROM d RETURNING id`, tenant, app, room, owner).Scan(&r.SessionID)
	if err != nil {
		t.Fatal("create push session", err)
	}
	err = db.QueryRowContext(t.Context(), `
		WITH r AS (INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input)
		   SELECT gen_random_uuid(),d.user_id,convert_to($1,'UTF8'),d.id,s.id,'immediate',
		    jsonb_build_object('participant',jsonb_build_object('actor_id',$4::text,'actor_type',$5::text))
		    FROM dots d JOIN sessions s ON s.dot_id=d.id WHERE s.id=$3 RETURNING id,session_id)
		INSERT INTO interop_tasks(scope_key,tenant_id,user_id,app_id,actor_id,actor_type,agent_id,protocol,task_id,request_hash,run_id,session_id)
		SELECT $6,$1,$8,$2,$4,$5,'dot-default','a2a',$7,sha256('request'),id,session_id FROM r RETURNING run_id,session_id`,
		tenant, app, r.SessionID, actor, kind, r.ScopeKey, r.TaskID, owner).Scan(&r.RunID, &r.SessionID)
	if err != nil {
		t.Fatal("create push task", err)
	}
	if _, err = db.ExecContext(t.Context(), `INSERT INTO session_events(id,session_id,seq_no,modality,role,external_message_id,participant)
		SELECT gen_random_uuid(),session_id,1,'TEXT','user',CASE WHEN $2 THEN 'ingress' END,
			CASE WHEN $2 THEN input->'participant' END FROM agent_runs WHERE id=$1`, r.RunID, business); err != nil {
		t.Fatal("create ingress event", err)
	}
	if _, err = db.ExecContext(t.Context(), `UPDATE sessions SET last_seq_no=1 WHERE id=$1`, r.SessionID); err != nil {
		t.Fatal("advance session", err)
	}
	if _, err = db.ExecContext(t.Context(), `UPDATE agent_runs SET checkpoint='{"OriginSeq":1,"WindowSeqs":[1]}',
		trigger_external_message_id=CASE WHEN $2 THEN 'ingress' END,origin_event_seq=CASE WHEN $2 THEN 1 END WHERE id=$1`, r.RunID, business); err != nil {
		t.Fatal("bind ingress to run", err)
	}
	return r
}

func TestPostgresA2APushAtomicSignedDelivery(t *testing.T) {
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	db := pushDatabase(t)
	p := Postgres{DB: db}
	const producer = "00-5a17ed125eb9051bd36374c90097c479-1f7b0242cde2b61a-01"
	ctx := telemetry.Extract(t.Context(), http.Header{"Baggage": {"private=local"}})
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE agent_definitions SET interop_config='{"a2a_enabled":true}' WHERE id='dot-default';
	INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES ('portal','Portal',sha256('app-key'),'["dot-default"]','ACTIVE')`)
	key := bytes.Repeat([]byte("k"), 32)
	for _, business := range []bool{false, true} {
		task := pushTaskFixture(t, db, business)
		exec(`UPDATE agent_runs SET run_trace_parent=$2, run_trace_state='fixture=push' WHERE id=$1`, task.RunID, producer)
		if err := p.SetPush(ctx, task, pushTestURL, key); err != nil {
			t.Fatal(err)
		}
		var stored []byte
		if err := db.QueryRowContext(ctx, "SELECT signing_key FROM a2a_push_configs WHERE run_id=$1", task.RunID).Scan(&stored); err != nil || bytes.Contains(stored, key) || !bytes.Contains(stored, []byte(`"key_id":"fixture"`)) {
			t.Fatal("push subscription signing key was not encrypted", err)
		}
		if endpoint, err := p.PushEndpoint(ctx, task); err != nil || endpoint != pushTestURL {
			t.Fatal("registration missing", err)
		}
		other := task
		other.ScopeKey = strings.Repeat("f", 64)
		if _, err := p.PushEndpoint(ctx, other); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("foreign scope read", err)
		}
		if err := p.SetPush(ctx, other, "", nil); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("foreign scope deleted notification", err)
		}
		count := func(want int) {
			t.Helper()
			var n int
			if err := db.QueryRowContext(ctx, "SELECT count(*) FROM outbox_events WHERE run_id=$1 AND a2a_push_id IS NOT NULL", task.RunID).Scan(&n); err != nil || n != want {
				t.Fatalf("outbox count %d, want %d: %v", n, want, err)
			}
		}
		count(0)
		const transition = `UPDATE agent_runs SET status=$2, updated_at=clock_timestamp() WHERE id=$1`
		for _, tc := range []struct{ run, state, event string }{
			{"COMPLETED", "completed", "run.completed"},
			{"FAILED", "failed", "run.failed"},
			{"QUARANTINED_POISON_PILL", "failed", "run.failed"},
			{"CANCELED", "canceled", "run.canceled"},
			{"WAITING_APPROVAL", "input-required", "interaction.hitl_required"},
			{"WAITING_USER_INPUT", "input-required", "interaction.ask_user"},
		} {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = tx.ExecContext(ctx, transition, task.RunID, tc.run); err != nil {
				tx.Rollback()
				t.Fatal(tc.run, err)
			}
			if business && tc.run == "QUARANTINED_POISON_PILL" {
				if _, err = tx.ExecContext(ctx, `UPDATE agent_runs SET input='{}' WHERE id=$1`, task.RunID); err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
				var authorized bool
				err = tx.QueryRowContext(ctx, "SELECT true"+pushAccess+pushJoin+" WHERE "+pushAllowed+pushMatch,
					task.ScopeKey, task.TaskID, task.RunID, task.SessionID, "app.portal", "owner").Scan(&authorized)
				if err != nil || !authorized {
					tx.Rollback()
					t.Fatal("lost actor binding after quarantine", err)
				}
			}
			var state, event string
			err = tx.QueryRowContext(ctx, `SELECT payload#>>'{status,state}',event_type FROM outbox_events WHERE run_id=$1 AND a2a_push_id IS NOT NULL`, task.RunID).Scan(&state, &event)
			if rollback := tx.Rollback(); err != nil || rollback != nil || state != tc.state || event != tc.event {
				t.Fatal("missing or incorrect transactional A2A status", tc.run, state, event, err, rollback)
			}
			count(0)
		}
		exec(transition, task.RunID, "COMPLETED")
		if err := p.SetPush(ctx, task, pushTestURL, key); err != nil {
			t.Fatal(err)
		}
		count(1)
		var sent atomic.Int32
		client := pushReceiver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			mac := hmac.New(sha256.New, key)
			mac.Write(body)
			if err != nil || !hmac.Equal([]byte(r.Header.Get("X-Lamp-Signature-256")), []byte("sha256="+hex.EncodeToString(mac.Sum(nil)))) ||
				r.Header.Get("Traceparent") != producer || r.Header.Get("Tracestate") != "fixture=push" ||
				r.Header.Get("X-Lamp-Event-ID") == "" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Baggage") != "" {
				t.Error("incorrect push signature or headers")
			}
			var payload struct {
				ID, SessionID string
				Status        struct {
					State     string
					Timestamp time.Time
				}
			}
			if json.Unmarshal(body, &payload) != nil || payload.ID != task.TaskID || payload.SessionID != task.SessionID || payload.Status.State != "completed" ||
				payload.Status.Timestamp.IsZero() || bytes.Contains(body, []byte(task.RunID)) || bytes.Contains(body, key) {
				t.Error("wrong A2A task status or private metadata exposed")
			}
			sent.Add(1)
			w.WriteHeader(204)
		}))
		dispatcher, err := New(p, func(context.Context, string) (string, []byte, bool, error) {
			t.Error("used business webhook credentials for A2A")
			return "", nil, false, nil
		}, nil, Config{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		dispatcher.pushClient = client
		once := func(expect int) {
			t.Helper()
			if n, err := dispatcher.Once(ctx); err != nil || n != expect {
				t.Fatalf("claimed %d, wanted %d: %v", n, expect, err)
			}
		}
		once(1)
		once(0)
		if sent.Load() != 1 {
			t.Fatal("signed delivery missing")
		}
		// A new generation after completion must get the current terminal
		// snapshot. Replacing it before dispatch fences the old destination.
		if err = p.SetPush(ctx, task, pushTestURL, bytes.Repeat([]byte("x"), 32)); err != nil {
			t.Fatal(err)
		}
		if err = p.SetPush(ctx, task, pushTestURL, key); err != nil {
			t.Fatal(err)
		}
		count(3)
		once(2)
		if sent.Load() != 2 {
			t.Fatal("obsolete configuration delivered")
		}
		if err = p.SetPush(ctx, task, pushTestURL, bytes.Repeat([]byte("z"), 32)); err != nil {
			t.Fatal(err)
		}
		exec(`UPDATE sessions SET active_head_seq_no=0,lineage_revision=1 WHERE id=$1`, task.SessionID)
		if _, err = p.PushEndpoint(ctx, task); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("rewound turn remained readable")
		}
		once(1)
		if sent.Load() != 2 {
			t.Fatal("delivered a rewound turn")
		}
		exec(`UPDATE sessions SET active_head_seq_no=1,lineage_revision=2 WHERE id=$1`, task.SessionID)
		if err = p.SetPush(ctx, task, pushTestURL, bytes.Repeat([]byte("y"), 32)); err != nil {
			t.Fatal(err)
		}
		if business {
			exec(`UPDATE tenant_apps SET interop_config='{"a2a_enabled":false}' WHERE id='portal'`)
			if _, err = p.PushEndpoint(ctx, task); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("ignored current app access")
			}
		} else {
			if err = p.SetPush(ctx, task, "", nil); err != nil {
				t.Fatal(err)
			}
			if endpoint, err := p.PushEndpoint(ctx, task); err != nil || endpoint != "" {
				t.Fatal("retained deleted subscription", err)
			}
		}
		once(1)
		if sent.Load() != 2 {
			t.Fatal("revoked callback received a delivery")
		}
	}
}

func TestPostgresScopedEnvelopeCredentials(t *testing.T) {
	db := pushDatabase(t)
	ctx := t.Context()
	secret := []byte("fixture-private-third-party-credential")
	ring, err := envelope.NewLocal("test", map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	vault := envelope.Credentials{DB: db, Keys: ring}
	if _, err = db.ExecContext(ctx, `INSERT INTO users(tenant_id,tenant_subject,subject)
	   VALUES(sha256('test'),'test','owner'),(sha256('other'),'other','owner')`); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"third_party", "mcp", "webhook"} {
		ref := envelope.CredentialRef{TenantID: "test", UserID: "owner", Kind: kind, Provider: "fixture"}
		if err = vault.Put(ctx, ref, secret); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		if err = db.QueryRowContext(ctx, "SELECT secret FROM user_credentials WHERE kind=$1", kind).Scan(&raw); err != nil || bytes.Contains(raw, secret) || !bytes.Contains(raw, []byte(`"key_id":"test"`)) {
			t.Fatal("credential persisted in wrong format", err)
		}
		if data, err := vault.Get(ctx, ref); err != nil || !bytes.Equal(data, secret) {
			t.Fatal("failed credential read", err)
		}
		other := ref
		other.TenantID = "other"
		if data, err := vault.Get(ctx, other); !errors.Is(err, sql.ErrNoRows) || data != nil {
			t.Fatal("cross-tenant secret returned")
		}
		wrong := vault
		wrong.Keys, _ = envelope.NewLocal("test", map[string][]byte{"test": bytes.Repeat([]byte{2}, 32)})
		if data, err := wrong.Get(ctx, ref); !errors.Is(err, envelope.ErrKey) || data != nil {
			t.Fatal("wrong key released a credential")
		}
	}
	if _, err = db.ExecContext(ctx, "UPDATE user_credentials SET secret=$1", secret); err == nil {
		t.Fatal("database accepted a plaintext credential")
	}
	if _, err = db.ExecContext(ctx, "UPDATE users SET erasing=true WHERE tenant_id=sha256('test')"); err != nil {
		t.Fatal(err)
	}
	ref := envelope.CredentialRef{TenantID: "test", UserID: "owner", Kind: "third_party", Provider: "fixture"}
	if _, err = vault.Get(ctx, ref); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("read from erasing owner", err)
	}
	if err = vault.Put(ctx, ref, secret); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("wrote to erasing owner", err)
	}
	if _, err = db.ExecContext(ctx, "UPDATE user_credentials SET secret=secret"); err == nil {
		t.Fatal("database failed to fence credential update during erasure")
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM user_agent_bindings WHERE user_id IN (SELECT id FROM users WHERE tenant_id=sha256('test'));
	    DELETE FROM users WHERE tenant_id=sha256('test')`); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM user_credentials").Scan(&count); err != nil || count != 0 {
		t.Fatal("wrapped user DEKs survived erasure", err)
	}
}

func TestOutboxTrialWrappingKeyIsolation(t *testing.T) {
	t.Setenv("LAMP_ENVELOPE_KEYS", "")
	first, err := (Postgres{}).WithLocalWrappingKey("trial", bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	second, err := (Postgres{}).WithLocalWrappingKey("trial", bytes.Repeat([]byte{2}, 32))
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte("private-webhook-signing-value-for-a-test")
	sealed, err := first.SealWebhook(t.Context(), "portal", pushTestURL, secret)
	if err != nil || bytes.Contains(sealed, secret) {
		t.Fatal("fixture signing secret was not encrypted", err)
	}
	if got, err := first.OpenWebhook(t.Context(), "portal", pushTestURL, sealed); err != nil || !bytes.Equal(got, secret) {
		t.Fatal("trial could not decrypt its own signing secret", err)
	}
	for _, other := range []Postgres{second, {}} {
		if got, err := other.OpenWebhook(t.Context(), "portal", pushTestURL, sealed); !errors.Is(err, envelope.ErrKey) || got != nil {
			t.Fatal("outbox released another trial's signing secret")
		}
	}
}

func TestPostgresEnvelopeRotationPreservesPushGeneration(t *testing.T) {
	db := pushDatabase(t)
	ctx := t.Context()
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"old","keys":{"old":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	secret := []byte("fixture-secret-for-rotation-test-12345")
	webhook, err := (Postgres{}).SealWebhook(ctx, "portal", pushTestURL, secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,webhook_url,webhook_signing_secret)
		VALUES ('portal','Portal',sha256('app-key'),'["dot-default"]','ACTIVE',$1,$2)`, pushTestURL, webhook); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE agent_definitions SET interop_config='{"a2a_enabled":true}' WHERE id='dot-default'`); err != nil {
		t.Fatal(err)
	}
	task := pushTaskFixture(t, db, false)
	p := Postgres{DB: db}
	if err = p.SetPush(ctx, task, pushTestURL, secret); err != nil {
		t.Fatal(err)
	}
	var generation string
	if err = db.QueryRowContext(ctx, "SELECT push_id FROM a2a_push_configs WHERE run_id=$1", task.RunID).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	keys, err := envelope.FromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	ref := envelope.CredentialRef{TenantID: "personal", UserID: "owner", Kind: "mcp", Provider: "fixture"}
	vault := envelope.Credentials{DB: db, Keys: keys}
	if err = vault.Put(ctx, ref, secret); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"new","keys":{"old":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=","new":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="}}`)
	keys, err = envelope.FromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{2, 1, 0} {
		if n, err := envelope.RotateBatch(ctx, db, keys, "old", 2); err != nil || n != want {
			t.Fatalf("selected %d records, want %d: %v", n, want, err)
		}
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"new","keys":{"new":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="}}`)
	if _, got, ok, err := p.WebhookDestination(ctx, "portal"); err != nil || !ok || !bytes.Equal(got, secret) {
		t.Fatal("webhook unreadable after rotation", err)
	}
	vault.Keys, err = envelope.FromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := vault.Get(ctx, ref); err != nil || !bytes.Equal(got, secret) {
		t.Fatal("credential unreadable after rotation", err)
	}
	if err = p.SetPush(ctx, task, pushTestURL, secret); err != nil {
		t.Fatal(err)
	}
	var stable bool
	if err = db.QueryRowContext(ctx, "SELECT push_id=$2 FROM a2a_push_configs WHERE run_id=$1", task.RunID, generation).Scan(&stable); err != nil || !stable {
		t.Fatal("rewrap invalidated push generation", err)
	}
}
