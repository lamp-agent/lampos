package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

const managedFixtureAgent = "order-briefing"

type managedStreamFixture struct {
	db     *sql.DB
	caller pulse.Caller
	room   func(string, string, pulse.Caller) string
	exec   func(string, ...any)
}

func newManagedStreamFixture(t *testing.T) managedStreamFixture {
	t.Helper()
	return managedStreamApp(t, false)
}

func managedStreamApp(t *testing.T, canary bool) managedStreamFixture {
	t.Helper()
	ctx := t.Context()
	db, creator, _ := fixture(t)
	repo := store.NewPostgres(db)
	const agent = managedFixtureAgent
	if _, err := repo.AgentRegistry().Create(ctx, creator.Owner,
		registry.Definition{ID: agent, Archetype: registry.TaskSpecialist, Visibility: registry.Private},
		registry.Version{SystemPrompt: "Summarize orders."}); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,developer_user_id,developer_agent_id,developer_canary_enabled)
		SELECT 'orders','Orders',sha256('orders-key'),jsonb_build_array(id),'ACTIVE',true,owner_user_id,id,$2
		FROM agent_definitions WHERE id=$1`, agent, canary)
	c := pulse.Caller{Owner: api.Scope{TenantID: "app.orders", UserID: "customer"}, ActorID: "buyer", ActorType: "HUMAN", AnalysisOnly: true}
	if _, _, err := repo.EnsureDot(ctx, c.Owner); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AgentRegistry().EnsureInstalled(ctx, c.Owner, agent); err != nil {
		t.Fatal(err)
	}
	room := func(topology, key string, actor pulse.Caller) string {
		t.Helper()
		r, err := repo.Ingress(ctx, store.ExternalMessage{
			Owner: c.Owner, AgentID: agent, AppID: "orders", Topology: topology, UpsertSession: true,
			ExternalSessionKey: key, ExternalMessageID: "seed-" + key, DeliveryMode: store.IngestOnly,
			Participant: api.Participant{ActorID: actor.ActorID, ActorType: actor.ActorType, DisplayName: "Buyer"},
			Text:        "Order notifications",
		})
		if err != nil {
			t.Fatal(err)
		}
		return r.SessionID
	}
	return managedStreamFixture{db: db, caller: c, room: room, exec: exec}
}

// Exercise the signed Gateway -> Scheduler contract with a private Agent,
// without enrolling the business or its creator in evolution.
func TestManagedEventStream(t *testing.T) {
	ctx := t.Context()
	const agent = managedFixtureAgent
	f := newManagedStreamFixture(t)
	db, c, room, exec := f.db, f.caller, f.room, f.exec
	spec := pulse.Spec{SessionID: room("DIRECT", "inbox", c), AgentID: agent, Kind: pulse.EventStream,
		Instruction: "Summarize the shipment.", OperationID: "watch-orders", MaxBatchSize: 2}
	control := &Store{DB: db, Keys: func(context.Context, pulse.Caller, string, string) ([]byte, error) {
		t.Error("managed app reached the signing key resolver")
		return nil, api.ErrForbidden
	}}
	cl := gatewayClient(t, &Host{Control: control})
	expect := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	denyCreate := func(caller pulse.Caller, alt pulse.Spec, want error) {
		t.Helper()
		_, err := cl.Create(ctx, caller, alt)
		expect(err, want)
	}
	wrong := c
	wrong.ActorID = "unknown"
	denyCreate(wrong, spec, pulse.ErrNotFound)
	legacy := c
	legacy.AnalysisOnly = false
	denyCreate(legacy, spec, api.ErrForbidden)
	for _, kind := range []string{"AGENT", "SYSTEM"} {
		bot := c
		bot.ActorType = kind
		alt := spec
		alt.SessionID = room("DIRECT", "bot-"+kind, bot)
		denyCreate(bot, alt, pulse.ErrNotFound)
		denyCreate(c, alt, pulse.ErrNotFound)
	}
	alt := spec
	alt.SessionID = room("GROUP", "group", c)
	denyCreate(c, alt, pulse.ErrNotFound)
	alt = spec
	alt.OperationID = ""
	denyCreate(c, alt, api.ErrInvalid)
	alt = spec
	alt.HMACSecretRef = "key"
	denyCreate(c, alt, api.ErrForbidden)
	now := time.Now().Add(time.Hour)
	alt = spec
	alt.Kind, alt.MaxBatchSize, alt.FireAt = pulse.OneShot, 0, &now
	denyCreate(c, alt, api.ErrForbidden)
	worker := c
	worker.Fence = &pulse.LeaseFence{SessionID: spec.SessionID, AgentID: agent, AgentVersion: 1, RunID: spec.SessionID, Epoch: 1}
	_, err := control.Create(ctx, worker, alt)
	expect(err, api.ErrForbidden)
	alt.Kind, alt.FireAt, alt.Cron = pulse.Cron, nil, "0 8 * * *"
	denyCreate(c, alt, api.ErrForbidden)
	alt.Snapshot = &pulse.Snapshot{Kind: pulse.SnapshotGmail, ConnectionID: spec.SessionID}
	denyCreate(c, alt, api.ErrForbidden)

	tr, err := cl.Create(ctx, c, spec)
	if err != nil || tr.ID == "" || tr.Revision != 1 {
		t.Fatal(tr, err)
	}
	retry, err := cl.Create(ctx, c, spec)
	if err != nil || retry.ID != tr.ID {
		t.Fatal("create retry", retry, err)
	}
	alt = spec
	alt.Instruction = "Changed"
	denyCreate(c, alt, api.ErrConflict)
	_, err = cl.Update(ctx, c, tr.ID, tr.Revision, alt)
	expect(err, api.ErrForbidden)
	if got, err := cl.Get(ctx, c, tr.ID); err != nil || got.Instruction != spec.Instruction {
		t.Fatal(got, err)
	}
	filter := pulse.Filter{SessionID: spec.SessionID, AgentID: agent, Kind: spec.Kind}
	if rows, err := cl.List(ctx, c, filter); err != nil || len(rows) != 1 || rows[0].ID != tr.ID {
		t.Fatal(rows, err)
	}
	for _, partial := range []pulse.Filter{{}, {SessionID: spec.SessionID, AgentID: agent}, {AgentID: agent, Kind: spec.Kind}, {SessionID: spec.SessionID, Kind: spec.Kind}} {
		_, err := cl.List(ctx, c, partial)
		expect(err, api.ErrInvalid)
	}
	if rows, err := cl.List(ctx, legacy, filter); err != nil || len(rows) != 0 {
		t.Fatal("legacy app access", rows, err)
	}
	body := []byte(`{"external_event_id":"first","trigger_revision":1,"payload":{"state":"ready"}}`)
	for _, change := range []func(*pulse.Caller){
		func(p *pulse.Caller) { p.ActorID = "other" },
		func(p *pulse.Caller) { p.ActorType = "AGENT" },
		func(p *pulse.Caller) { p.Owner.UserID = "other" },
		func(p *pulse.Caller) { p.Owner.TenantID = "app.other" },
	} {
		other := c
		change(&other)
		_, err = cl.Get(ctx, other, tr.ID)
		expect(err, pulse.ErrNotFound)
		_, err = cl.Ingest(ctx, other, tr.ID, body, "")
		expect(err, pulse.ErrNotFound)
		expect(cl.Cancel(ctx, other, tr.ID, tr.Revision), pulse.ErrNotFound)
	}
	for _, bad := range []string{
		`{"external_event_id":"first","payload":{}}`,
		`{"external_event_id":"first","trigger_revision":1,"payload":[]}`,
		`{"external_event_id":"first","trigger_revision":1,"payload":null}`,
		`{"external_event_id":"first","trigger_revision":1,"payload":{},"trigger_revision":1}`,
		`{"external_event_id":"first","trigger_revision":1,"Payload":{}}`,
	} {
		_, err := cl.Ingest(ctx, c, tr.ID, []byte(bad), "")
		expect(err, api.ErrInvalid)
	}
	for _, adapter := range []string{`null`, `""`, `"trigger.generic"`, `"extension.alert"`} {
		event := fmt.Sprintf(`{"external_event_id":"first","trigger_revision":1,"payload":{},"adapter":%s}`, adapter)
		_, err := cl.Ingest(ctx, c, tr.ID, []byte(event), "")
		expect(err, api.ErrForbidden)
	}
	_, err = cl.Ingest(ctx, c, tr.ID, body, "sha256=unused")
	expect(err, api.ErrForbidden)
	_, err = cl.Ingest(ctx, c, tr.ID, []byte(`{"external_event_id":"first","trigger_revision":2,"payload":{}}`), "")
	expect(err, pulse.ErrRevisionConflict)

	ingest := func(id string, raw []byte, duplicate bool) {
		t.Helper()
		rc, err := cl.Ingest(ctx, c, id, raw, "")
		if err != nil || rc.Duplicate != duplicate {
			t.Fatalf("duplicate=%v receipt=%+v error=%v", duplicate, rc, err)
		}
	}
	ingest(tr.ID, body, false)
	ingest(tr.ID, body, true)
	_, err = cl.Ingest(ctx, c, tr.ID, []byte(`{"external_event_id":"first","trigger_revision":1,"payload":{}}`), "")
	expect(err, api.ErrConflict)
	ingest(tr.ID, []byte(`{"external_event_id":"second","trigger_revision":1,"payload":{}}`), false)
	tick := func(want int) {
		t.Helper()
		stats, err := (Pulse{DB: db}).Tick(ctx)
		if err != nil || stats.Fired != want {
			t.Fatalf("want %d fires, got %+v, %v", want, stats, err)
		}
	}
	tick(1)
	tick(0)
	ingest(tr.ID, body, true)
	var raw []byte
	var origin, phase string
	var pinned bool
	err = db.QueryRowContext(ctx, `SELECT r.input,r.origin,r.checkpoint_phase,r.checkpoint=jsonb_build_object(
			'checkpoint_version',$2::integer,'phase','STEP_COMMITTED') AND r.run_overrides='{}'::jsonb
		FROM agent_runs r JOIN trigger_firings f ON f.run_id=r.id WHERE f.trigger_id=$1`, tr.ID, api.BriefingCheckpointVersion).
		Scan(&raw, &origin, &phase, &pinned)
	var in scheduledInput
	if err != nil || !pinned || phase != "STEP_COMMITTED" || origin != "PROACTIVE_EVENT_BATCH" ||
		json.Unmarshal(raw, &in) != nil || !in.AnalysisOnly || in.Participant == nil || in.Participant.ActorID != c.ActorID ||
		in.Participant.ActorType != c.ActorType || in.Text != spec.Instruction || len(in.Events) != 2 ||
		in.Events[0].ExternalID != "first" || in.Events[1].ExternalID != "second" {
		t.Fatalf("invalid briefing admission: %v, %v, %s, %s, %+v", err, pinned, phase, origin, in)
	}
	expect(cl.Cancel(ctx, c, tr.ID, 9), pulse.ErrRevisionConflict)
	expect(cl.Cancel(ctx, c, tr.ID, 1), nil)
	expect(cl.Cancel(ctx, c, tr.ID, 1), nil)
	_, err = cl.Ingest(ctx, c, tr.ID, body, "")
	expect(err, pulse.ErrRevisionConflict)

	// The first admission did not grant permanent room membership. Losing the
	// local authoring event must also suppress pending work at the next fire.
	spec.OperationID, spec.MaxBatchSize = "watch-again", 1
	next, err := cl.Create(ctx, c, spec)
	expect(err, nil)
	ingest(next.ID, body, false)
	exec(`UPDATE sessions SET active_head_seq_no=0 WHERE id=$1`, spec.SessionID)
	_, err = cl.Get(ctx, c, next.ID)
	expect(err, pulse.ErrNotFound)
	if rows, err := cl.List(ctx, c, filter); err != nil || len(rows) != 0 {
		t.Fatal("visible after losing participation", rows, err)
	}
	tick(0)
	var retired bool
	err = db.QueryRowContext(ctx, `SELECT t.status='CANCELED' AND t.revision=2 AND b.payload IS NULL AND b.consumed_at IS NOT NULL
		FROM triggers t JOIN trigger_event_buffer b ON b.trigger_id=t.id WHERE t.id=$1`, next.ID).Scan(&retired)
	if err != nil || !retired {
		t.Fatal("retained revoked event", retired, err)
	}
	exec(`UPDATE sessions SET active_head_seq_no=NULL WHERE id=$1`, spec.SessionID)
	spec.OperationID = "before-disable"
	next, err = cl.Create(ctx, c, spec)
	expect(err, nil)
	ingest(next.ID, body, false)
	exec(`UPDATE tenant_apps SET status='DISABLED' WHERE id='orders'`)
	_, err = cl.Get(ctx, c, next.ID)
	expect(err, pulse.ErrNotFound)
	_, err = cl.Ingest(ctx, c, next.ID, body, "")
	expect(err, pulse.ErrNotFound)
	tick(0)
}
