package scheduler

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	rooms "github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

func gatewayClient(t *testing.T, h *Host) *client.Client {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := json.Marshal(map[string]any{"keys": []any{map[string]string{"kty": "OKP", "crv": "Ed25519", "kid": "ingress", "x": base64.RawURLEncoding.EncodeToString(pub), "iss": "spiffe://lamp/svc/gateway"}}})
	if err != nil {
		t.Fatal(err)
	}
	auth, err := identity.NewAuthority(identity.Gateway, "ingress", priv, jwks)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := identity.NewWorkloadVerifier(identity.Scheduler, jwks)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h.Handler(rpc.NewHandler(h.Control, verifier)))
	t.Cleanup(srv.Close)
	cl, err := client.New(srv.URL, func() (string, error) { return auth.MintWorkload(identity.Scheduler) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func TestSignedTriggerAdapterHotInstall(t *testing.T) {
	db, c, sid := fixture(t)
	ctx := t.Context()
	key := []byte(strings.Repeat("k", 32))
	r, err := newAdapters(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &Host{log: slog.Default(), Control: &Store{DB: db, Adapters: r, Keys: func(context.Context, pulse.Caller, string, string) ([]byte, error) { return key, nil }}}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	cl := gatewayClient(t, h)
	tr, err := cl.Create(ctx, c, pulse.Spec{SessionID: sid, AgentID: "dot-default", Kind: pulse.EventStream, HMACSecretRef: "events", Instruction: "report", MaxBatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	sign := func(buf []byte) string {
		mac := hmac.New(sha256.New, key)
		mac.Write(buf)
		return "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	b := []byte(`{"external_event_id":"first","adapter":"extension.release","payload":{"action":"published","other":"drop"}}`)
	submit := func(body []byte) (pulse.Receipt, error) { return cl.Ingest(ctx, c, tr.ID, body, sign(body)) }
	if _, err := cl.Ingest(ctx, c, tr.ID, b, "bad"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("authorization must precede resolution", err)
	}
	packages := store.NewPostgres(db)
	scope := extension.Scope{TenantID: c.Owner.TenantID, AgentID: tr.AgentID}
	m := extension.Manifest{ID: "watch", Version: "1.0.0", Triggers: []extension.Trigger{{Source: "release", Transform: "({result: input.action})"}}}
	if err := packages.Install(ctx, extension.Scope{TenantID: "other", AgentID: tr.AgentID}, m); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(b); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("wrong tenant package selected", err)
	}
	if err := packages.Install(ctx, scope, m); err != nil {
		t.Fatal(err)
	}
	if rc, err := submit(b); err != nil || rc.Duplicate {
		t.Fatal(rc, err)
	}
	if err := packages.Remove(ctx, scope, m.ID); err != nil {
		t.Fatal(err)
	}
	if rc, err := submit(b); err != nil || !rc.Duplicate {
		t.Fatal("replayed after removal", rc, err)
	}
	otherAdapter := []byte(strings.Replace(string(b), "extension.release", "trigger.generic", 1))
	if _, err := submit(otherAdapter); !errors.Is(err, api.ErrConflict) {
		t.Fatal("same external ID rebound to adapter", err)
	}
	next := []byte(strings.Replace(string(b), "first", "second", 1))
	if _, err := submit(next); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("stale adapter after removal", err)
	}
	if stats, err := (Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatal(stats, err)
	}
	var valid bool
	if err := db.QueryRowContext(ctx, `SELECT (input->'events'->0->'payload')::jsonb = '{"result":"published"}'::jsonb FROM agent_runs WHERE origin='PROACTIVE_EVENT_BATCH'`).Scan(&valid); err != nil || !valid {
		t.Fatal("transformed payload did not reach the run", err)
	}
}

func TestSchedulerPublishesTriggerHealth(t *testing.T) {
	db, _, _ := fixture(t)
	ctx := t.Context()
	r, err := newAdapters(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &Host{log: slog.Default(), Control: &Store{DB: db, Adapters: r}}
	defer h.Close()
	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); h.publishAdapters(work) }()
	defer func() { stop(); <-done }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		list, err := store.Live(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) == len(r.List(ctx)) && len(list) != 0 {
			for _, d := range list {
				if _, ok := r.Lookup(d.ID); !ok || d.Kind != plugin.SlotTriggerAdapter || d.Health != "healthy" {
					t.Fatal(d.ID, d.Health)
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("scheduler plugins missing", len(list))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestBusinessTriggerUsesOnlyCurrentApplicationPackage(t *testing.T) {
	db, _, _ := fixture(t)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
		VALUES('portal','Portal',sha256('portal-key'),'["dot-default"]','ACTIVE')`); err != nil {
		t.Fatal(err)
	}
	c := pulse.Caller{Owner: api.Scope{TenantID: "app.portal", UserID: "room"}, ActorID: "subscriber", ActorType: "HUMAN"}
	room, err := rooms.NewPostgres(db).Ingress(ctx, rooms.ExternalMessage{
		Owner: c.Owner, AppID: "portal", AgentID: api.DefaultAgentID, ExternalSessionKey: "monitor", ExternalMessageID: "message-1",
		Text: "track status", DeliveryMode: rooms.IngestOnly, Topology: "GROUP", UpsertSession: true,
		Participant: api.Participant{ActorType: c.ActorType, ActorID: c.ActorID, DisplayName: "Subscriber"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cl := gatewayClient(t, &Host{Control: &Store{DB: db}})
	tr, err := cl.Create(ctx, c, pulse.Spec{SessionID: room.SessionID, AgentID: api.DefaultAgentID, Kind: pulse.EventStream, Instruction: "watch"})
	if err != nil {
		t.Fatal(err)
	}
	packages := store.NewPostgres(db)
	m := extension.Manifest{ID: "watch", Version: "1.0.0", Triggers: []extension.Trigger{{Source: "alert", Transform: "({status: input.previous})"}}}
	if err := packages.Install(ctx, extension.Scope{TenantID: "personal", AgentID: tr.AgentID}, m); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"external_event_id":"one","adapter":"extension.alert","payload":{"previous":"pending","current":"done"}}`)
	if _, err := cl.Ingest(ctx, c, tr.ID, body, ""); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("application inherited personal plugin", err)
	}
	target := extension.Scope{TenantID: c.Owner.TenantID, AppID: "portal"}
	if err := packages.Install(ctx, target, m); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Ingest(ctx, c, tr.ID, body, ""); err != nil {
		t.Fatal(err)
	}
	m.Version = "1.1.0"
	m.Triggers[0].Transform = "({status: input.current})"
	if err := packages.Install(ctx, target, m); err != nil {
		t.Fatal(err)
	}
	next := []byte(strings.Replace(string(body), `"one"`, `"two"`, 1))
	wrong := c
	wrong.ActorID = "different"
	if _, err := cl.Ingest(ctx, wrong, tr.ID, next, ""); !errors.Is(err, pulse.ErrNotFound) {
		t.Fatal("another participant submitted event", err)
	}
	if _, err := cl.Ingest(ctx, c, tr.ID, next, ""); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := db.QueryRowContext(ctx, `SELECT string_agg(payload->>'status',',' ORDER BY seq_no) FROM trigger_event_buffer WHERE trigger_id=$1`, tr.ID).Scan(&got); err != nil || got != "pending,done" {
		t.Fatal(got, err)
	}
}
