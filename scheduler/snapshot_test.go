package scheduler

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func TestPersonalTriggerSnapshots(t *testing.T) {
	db, caller, sid := fixture(t)
	ctx := t.Context()
	s := Store{DB: db}
	newAccount := func(session, label, provider string, scopes ...string) string {
		t.Helper()
		data, err := json.Marshal(scopes)
		if err != nil {
			t.Fatal(err)
		}
		var id string
		err = db.QueryRowContext(ctx, `INSERT INTO user_oauth_connections
			(user_id,provider,account_label,scopes,encrypted_access_token,key_version)
			SELECT d.user_id,$2,$3,$4,convert_to('lamp:v1:'||repeat('x',100),'UTF8'),'fixture'
			FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=$1 RETURNING id`,
			session, provider, label, string(data)).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	const base = "https://www.googleapis.com/auth/"
	const gmail, events = base + "gmail.readonly", base + "calendar.events.readonly"
	account := newAccount(sid, "personal", "google", gmail)
	calendar := newAccount(sid, "work", "google", events)
	_, other, err := store.NewPostgres(db).EnsureDot(ctx, api.Scope{TenantID: "other", UserID: caller.Owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	spec := pulse.Spec{SessionID: sid, AgentID: "dot-default", Kind: pulse.Cron, Cron: "@hourly", Instruction: "Briefing", OperationID: "first",
		Snapshot: &pulse.Snapshot{Kind: pulse.SnapshotGmail, ConnectionID: strings.ToUpper(account)}}
	for _, id := range []string{
		newAccount(other.ID, "foreign", "google", gmail),
		newAccount(sid, "other-provider", "github", gmail),
		newAccount(sid, "mixed", "google", gmail, base+"gmail.send"),
		calendar,
	} {
		bad := spec
		bad.Snapshot = &pulse.Snapshot{Kind: pulse.SnapshotGmail, ConnectionID: id}
		if _, err := s.Create(ctx, caller, bad); !errors.Is(err, api.ErrForbidden) {
			t.Errorf("unexpected account authorization: %v", err)
		}
	}
	delegated := caller
	delegated.Fence = &pulse.LeaseFence{}
	if _, err := s.Create(ctx, delegated, spec); !errors.Is(err, api.ErrForbidden) {
		t.Errorf("delegated snapshot: %v", err)
	}
	bad := spec
	bad.Kind, bad.Cron = pulse.EventStream, ""
	if _, err := s.Create(ctx, caller, bad); !errors.Is(err, api.ErrInvalid) {
		t.Errorf("event snapshot: %v", err)
	}
	tr, err := s.Create(ctx, caller, spec)
	if err != nil || tr.Snapshot == nil || tr.Snapshot.ConnectionID != account || tr.Revision != 1 {
		t.Fatalf("created trigger %+v, err=%v", tr, err)
	}
	again, err := s.Create(ctx, caller, tr.Spec)
	if err != nil || again.ID != tr.ID {
		t.Fatalf("creation receipt retry failed: %v", err)
	}
	list, err := s.List(ctx, caller, pulse.Filter{})
	if err != nil || len(list) != 1 || list[0].Snapshot == nil || *list[0].Snapshot != *tr.Snapshot {
		t.Fatalf("list: %+v %v", list, err)
	}
	spec.Snapshot = &pulse.Snapshot{Kind: pulse.SnapshotCalendar, ConnectionID: calendar}
	if _, err := s.Create(ctx, caller, spec); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("snapshot omitted from creation hash: %v", err)
	}
	tr, err = s.Update(ctx, caller, tr.ID, tr.Revision, spec)
	if err != nil || tr.Revision != 2 || tr.Snapshot == nil || *tr.Snapshot != *spec.Snapshot {
		t.Fatalf("update: %+v %v", tr, err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second' WHERE id=$1", tr.ID); err != nil {
		t.Fatal(err)
	}
	if stats, err := (Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatalf("fire: %+v %v", stats, err)
	}
	var raw string
	if err := db.QueryRowContext(ctx, `SELECT r.input::text FROM trigger_firings f JOIN agent_runs r ON r.id=f.run_id WHERE trigger_id=$1`, tr.ID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var input scheduledInput
	if json.Unmarshal([]byte(raw), &input) != nil || input.SnapshotRevision != 2 || strings.Contains(raw, calendar) || strings.Contains(raw, pulse.SnapshotCalendar) || strings.Contains(raw, "connection_id") {
		t.Fatalf("firing did not carry just the snapshot revision: %s", raw)
	}
	if _, err := db.ExecContext(ctx, `UPDATE user_oauth_connections SET status='REVOKED',encrypted_access_token=''::bytea WHERE id=$1`, calendar); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Update(ctx, caller, tr.ID, tr.Revision, spec); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked account accepted: %v", err)
	}
	spec.Snapshot = nil
	tr, err = s.Update(ctx, caller, tr.ID, tr.Revision, spec)
	if err != nil || tr.Snapshot != nil || tr.Revision != 3 {
		t.Fatalf("detach: %+v %v", tr, err)
	}

	// A disabled Gmail grant cannot degrade to an ordinary scheduled model
	// request, nor can a suspended template silently switch to a new source.
	spec.Snapshot = &pulse.Snapshot{Kind: pulse.SnapshotGmail, ConnectionID: account}
	tr, err = s.Update(ctx, caller, tr.ID, tr.Revision, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE user_oauth_connections SET id=gen_random_uuid() WHERE id=$1`, account); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second' WHERE id=$1`, tr.ID); err != nil {
		t.Fatal(err)
	}
	if stats, err := (Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 0 {
		t.Fatalf("queued a disabled read: %+v %v", stats, err)
	}
	list, err = s.List(ctx, caller, pulse.Filter{})
	if err != nil || len(list) != 1 || list[0].PauseReason != pulse.PauseConnectionUnavailable || list[0].NextFireAt != nil || list[0].Revision != tr.Revision+1 {
		t.Fatalf("wrong pause projection: %+v %v", list, err)
	}
	newTemplate := spec
	newTemplate.Snapshot = &pulse.Snapshot{Kind: pulse.SnapshotCalendar, ConnectionID: newAccount(sid, "different", "google", events)}
	if _, err := s.Update(ctx, caller, tr.ID, list[0].Revision, newTemplate); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("changed template on resume: %v", err)
	}
	spec.Snapshot.ConnectionID = newAccount(sid, "reconnected", "google", gmail)
	tr, err = s.Update(ctx, caller, tr.ID, list[0].Revision, spec)
	if err != nil || tr.PauseReason != "" || tr.NextFireAt == nil {
		t.Fatalf("resume: %+v %v", tr, err)
	}
}

func TestSnapshotMigrationRoundTrip(t *testing.T) {
	db, caller, sid := fixture(t)
	ctx := t.Context()
	// A later migration can depend on snapshots. Only roll back from 0034.
	var version int
	if err := db.QueryRowContext(ctx, "SELECT version FROM lamp_schema_version WHERE id=1").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 34 {
		t.Skip("requires schema version 34")
	}
	s := Store{DB: db}
	tr, err := s.Create(ctx, caller, pulse.Spec{SessionID: sid, AgentID: "dot-default", Kind: pulse.Cron, Cron: "@hourly", Instruction: "keep"})
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		`{}`,
		`{"kind":"gmail_unread_counts"}`,
		`{"kind":"gmail_unread_counts","connection_id":"invalid"}`,
		`{"kind":"gmail_unread_counts","connection_id":"141745f0-26d1-4508-ba42-9f4418c329cc","url":"untrusted"}`,
	} {
		if _, err := db.ExecContext(ctx, "UPDATE triggers SET snapshot=$2 WHERE id=$1", tr.ID, invalid); err == nil {
			t.Fatal("invalid snapshot passed storage constraint")
		}
	}
	down, err := os.ReadFile("../deploy/postgres/migrations/0034_personal_trigger_snapshots.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE triggers SET snapshot=jsonb_build_object(
		'kind','gmail_unread_counts','connection_id',gen_random_uuid()) WHERE id=$1`, tr.ID); err != nil {
		t.Fatal(err)
	}
	if err := pgpool.ApplyMigration(ctx, db, down); err == nil || !strings.Contains(err.Error(), "detach or cancel") {
		t.Fatalf("rollback should protect active snapshot: %v", err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE triggers SET snapshot=NULL WHERE id=$1", tr.ID); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"down", "up"} {
		raw, err := os.ReadFile("../deploy/postgres/migrations/0034_personal_trigger_snapshots." + dir + ".sql")
		if err != nil {
			t.Fatal(err)
		}
		if err := pgpool.ApplyMigration(ctx, db, raw); err != nil {
			t.Fatal(err)
		}
	}
	after, err := s.Get(ctx, caller, tr.ID)
	if err != nil || after.Snapshot != nil || after.Revision != tr.Revision || after.Instruction != tr.Instruction {
		t.Errorf("existing cron lost during migration: %+v %v", after, err)
	}
}
