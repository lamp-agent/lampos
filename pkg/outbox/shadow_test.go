package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
)

type pushResolutionSpy struct {
	*Memory
	resolutions atomic.Int32
}

func drillContext(t *testing.T, drillID string) context.Context {
	t.Helper()
	scope, err := traffic.ForOwner("app."+drillID, "drill_owner")
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), scope)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func (s *pushResolutionSpy) resolvePush(context.Context, Claim) (string, []byte, bool, error) {
	s.resolutions.Add(1)
	return "", nil, false, nil
}

func TestShadowOutboxNeverResolvesDestinations(t *testing.T) {
	var posts, secrets atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer live.Close()
	q := &pushResolutionSpy{Memory: &Memory{}}
	d, err := New(q, func(context.Context, string) (string, []byte, bool, error) {
		secrets.Add(1)
		return live.URL, []byte("fixture"), true, nil
	}, live.Client(), Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, push := range []string{"", "synthetic-a2a"} {
		e := wire.Event{ID: "event-" + push, AppID: "drill_im", DrillID: "drill_im", TrafficClass: traffic.DrillShadow,
			PushID: push, Type: "proactive.message", Payload: json.RawMessage(`{"text":"synthetic reply"}`)}
		q.Enqueue(live.URL, e)
		if n, err := d.Once(ctx); n != 1 || err != nil {
			t.Fatal("dispatch to internal sink", n, err)
		}
		if got, ok, err := q.ReadDrillWebhook(ctx, "drill_im", e.ID); err != nil || !ok || !bytes.Equal(got.Payload, e.Payload) || got.Type != e.Type {
			t.Fatal("missing scoped receipt", err)
		}
		if _, ok, _ := q.ReadDrillWebhook(ctx, "drill_other", e.ID); ok {
			t.Fatal("receipt crossed drill boundary")
		}
		q.Enqueue(live.URL, e)
		if n, err := d.Once(ctx); n != 0 || err != nil {
			t.Fatal("duplicate event returned to the queue", n, err)
		}
	}
	for _, e := range []wire.Event{
		{ID: "mixed-real", AppID: "customer", DrillID: "drill_im", TrafficClass: traffic.DrillShadow},
		{ID: "mixed-drill", AppID: "drill_im", TrafficClass: traffic.Live},
		{ID: "unknown", AppID: "customer", TrafficClass: "BAD"},
	} {
		q.Enqueue(live.URL, e)
		if n, err := d.Once(ctx); n != 1 || err != nil || q.rows[e.ID].state != DeadLetter {
			t.Fatal("invalid provenance did not fail closed", e.ID, n, err)
		}
	}
	if posts.Load() != 0 || secrets.Load() != 0 || q.resolutions.Load() != 0 {
		t.Fatalf("shadow reached live services: posts=%d application resolutions=%d push resolutions=%d", posts.Load(), secrets.Load(), q.resolutions.Load())
	}
	q.Enqueue(live.URL, wire.Event{ID: "live", AppID: "customer", Payload: json.RawMessage(`{}`)})
	if n, err := d.Once(ctx); n != 1 || err != nil || posts.Load() != 1 || secrets.Load() != 1 {
		t.Fatal("control delivery failed", n, err)
	}
	q.PurgeDrillWebhooks("drill_im")
	if _, ok, _ := q.ReadDrillWebhook(ctx, "drill_im", "event-"); ok {
		t.Fatal("drill receipt retained after purge")
	}
}

func TestMemoryShadowCaptureFencesAndUsesCommittedPayload(t *testing.T) {
	q := &Memory{}
	ctx := t.Context()
	e := wire.Event{ID: "one", AppID: "drill_im", TrafficClass: traffic.DrillShadow, DrillID: "drill_im", Payload: json.RawMessage(`{"status":"accepted"}`)}
	q.Enqueue("", e)
	first, err := q.Claim(ctx, 1, time.Minute, 4)
	if err != nil || len(first) != 1 {
		t.Fatal(err)
	}
	q.rows[e.ID].available = time.Now().Add(-time.Hour)
	current, err := q.Claim(ctx, 1, time.Minute, 4)
	if err != nil || len(current) != 1 {
		t.Fatal(err)
	}
	if err = q.CaptureDrillWebhook(ctx, first[0]); err != ErrStaleClaim {
		t.Fatal("stale receipt accepted", err)
	}
	if err = q.Finish(ctx, current[0], Outcome{State: Delivered}); err != ErrStaleClaim {
		t.Fatal("shadow delivery acknowledged without receipt", err)
	}
	current[0].Payload = json.RawMessage(`{"status":"other"}`)
	if err = q.CaptureDrillWebhook(ctx, current[0]); err != nil {
		t.Fatal(err)
	}
	got, ok, err := q.ReadDrillWebhook(ctx, e.DrillID, e.ID)
	if err != nil || !ok || !bytes.Equal(got.Payload, e.Payload) {
		t.Fatal("stored claim caller's mutable payload", err)
	}
}

func TestShadowClaimLeavesOtherQueuesUntouched(t *testing.T) {
	q := &Memory{}
	for _, id := range []string{"drill_alpha", "drill_beta"} {
		q.Enqueue("", wire.Event{ID: id, AppID: id, TrafficClass: traffic.DrillShadow, DrillID: id})
	}
	q.Enqueue("", wire.Event{ID: "live", AppID: "customer"})
	q.Enqueue("", wire.Event{ID: "expired", AppID: "drill_beta", TrafficClass: traffic.DrillShadow, DrillID: "drill_beta"})
	q.rows["expired"].expires = time.Now().Add(-time.Second)
	claims, err := q.Claim(drillContext(t, "drill_beta"), 8, time.Minute, 2)
	if err != nil || len(claims) != 1 || claims[0].ID != "drill_beta" {
		t.Fatal("cross-compartment claims", claims, err)
	}
	for _, id := range []string{"live", "drill_alpha"} {
		if q.rows[id].state != Pending || q.rows[id].Attempt != 0 {
			t.Fatal("foreign queue touched", id)
		}
	}
	if q.rows["expired"] != nil {
		t.Fatal("drill queue retained an expired event")
	}
}

func TestPostgresShadowCommitToWebhookInspector(t *testing.T) {
	ctx := t.Context()
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	const drillID = "drill_refunds"
	db := pushDatabase(t)
	queue := Postgres{DB: db}
	var posts, lookups atomic.Int32
	spy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer spy.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE agent_definitions SET interop_config='{"a2a_enabled":true}' WHERE id='dot-default'`)
	key := bytes.Repeat([]byte("f"), 32)
	sealed, err := (Postgres{}).SealWebhook(ctx, drillID, spy.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,webhook_url,webhook_signing_secret)
	    VALUES($1,'drill fixture',sha256('app-key'),'["dot-default"]','ACTIVE',$2,$3)`, drillID, spy.URL, sealed)
	task := ownedPushTask(t, db, drillID, "drill_owner")
	// A reserved domain is intentionally unresolvable. Shadow registration
	// can validate its URL and authorize the task without a DNS lookup.
	if err = queue.SetPush(ctx, task, "https://events.invalid/drill", key); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE agent_runs SET status='COMPLETED' WHERE id=$1`, task.RunID)
	live := pushTaskFixture(t, db, false)
	if err = queue.SetPush(ctx, live, pushTestURL, key); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE agent_runs SET status='COMPLETED' WHERE id=$1`, live.RunID)
	ctx = drillContext(t, drillID)
	if endpoint, err := queue.PushEndpoint(ctx, live); endpoint != "" || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("read foreign push subscription", err)
	}
	if err := queue.SetPush(ctx, live, "", nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("removed foreign push subscription", err)
	}
	if _, _, _, err := queue.WebhookDestination(ctx, "live"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("looked up live app credentials", err)
	}
	var count int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM outbox_events WHERE run_id=$1 AND traffic_class='DRILL_SHADOW' AND drill_id=$2 AND endpoint=''`, task.RunID, drillID).Scan(&count); err != nil || count != 2 {
		t.Fatal("missing scrubbed business/push events", count, err)
	}
	claims, err := queue.Claim(ctx, 2, time.Minute, 5)
	if err != nil || len(claims) != 2 {
		t.Fatal("claim shadow batch", len(claims), err)
	}
	exec(`UPDATE outbox_events SET available_at=statement_timestamp()-interval '1 hour' WHERE run_id=$1`, task.RunID)
	if err := queue.CaptureDrillWebhook(ctx, claims[0]); !errors.Is(err, ErrStaleClaim) {
		t.Fatal("expired claim captured an event", err)
	}
	d, err := New(queue, func(context.Context, string) (string, []byte, bool, error) {
		lookups.Add(1)
		return spy.URL, key, true, nil
	}, spy.Client(), Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	d.pushClient = pushReceiver(t, spy.Config.Handler)
	if n, err := d.Once(ctx); err != nil || n != 2 {
		t.Fatal("route committed shadow deliveries", n, err)
	}
	if posts.Load() != 0 || lookups.Load() != 0 {
		t.Fatal("shadow resolved or notified live callback", lookups.Load(), posts.Load())
	}
	for _, c := range claims {
		e, ok, err := queue.ReadDrillWebhook(ctx, drillID, c.ID)
		if err != nil || !ok || e.RunID != task.RunID || e.TrafficClass != traffic.DrillShadow || !bytes.Equal(e.Payload, c.Payload) {
			t.Fatal("failed to inspect canonical receipt", ok, err)
		}
		if _, ok, err := queue.ReadDrillWebhook(drillContext(t, "drill_other"), drillID, c.ID); ok || !errors.Is(err, traffic.ErrChaosOnRealUserForbidden) {
			t.Fatal("foreign drill read receipt", err)
		}
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM drill_webhook_receipts d JOIN outbox_events e USING (event_id)
	    WHERE e.state='DELIVERED' AND e.run_id=$1 AND d.drill_id=$2 AND d.payload=e.payload AND d.event_type=e.event_type`, task.RunID, drillID).Scan(&count); err != nil || count != 2 {
		t.Fatal("incorrect fenced receipts", count, err)
	}
	if n, err := d.Once(ctx); err != nil || n != 0 {
		t.Fatal("duplicate delivery", n, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM outbox_events WHERE run_id=$1 AND traffic_class='LIVE' AND state='PENDING' AND attempts=0`, live.RunID).Scan(&count); err != nil || count != 1 {
		t.Fatal("drill dispatcher disturbed pending live delivery", count, err)
	}
	exec(`DELETE FROM outbox_events WHERE run_id=$1`, task.RunID)
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM drill_webhook_receipts WHERE drill_id=$1`, drillID).Scan(&count); err != nil || count != 0 {
		t.Fatal("orphaned receipts", count, err)
	}
}
