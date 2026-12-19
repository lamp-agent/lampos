package pgstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestExternalIMPostgresPublicationDuringAdmission(t *testing.T) {
	db, ingress := isolatedDispatchPools(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	q := contracts.ExternalMessage{
		Owner: api.Scope{TenantID: "app.im", UserID: "owner"}, AppID: "im", AgentID: "im-worker",
		ExternalSessionKey: "room", ExternalMessageID: "seed", UpsertSession: true, DeliveryMode: contracts.IngestOnly, Text: "Hello",
		Participant: api.Participant{ActorID: "reader", DisplayName: "Reader", ActorType: "HUMAN"},
	}
	if _, err := db.db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
        VALUES('im','IM',decode(repeat('ac',32),'hex'),'["im-worker"]','ACTIVE')`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.EnsureDot(ctx, q.Owner); err != nil {
		t.Fatal(err)
	}
	catalog := db.AgentRegistry()
	def := registry.Definition{ID: q.AgentID, Visibility: registry.Private, Archetype: registry.TaskSpecialist}
	if _, err := catalog.Create(ctx, q.Owner, def, registry.Version{SystemPrompt: "v1"}); err != nil {
		t.Fatal(err)
	}
	seed, err := db.Ingress(ctx, q)
	if err != nil {
		t.Fatal(err)
	}

	// pgSession takes a v1 statement snapshot before waiting on the row.
	// Wait for that exact lock conflict, then publish through the registry.
	block, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback()
	if err := block.QueryRowContext(ctx, "SELECT id FROM sessions WHERE id=$1 FOR UPDATE", seed.SessionID).Scan(&q.SessionID); err != nil {
		t.Fatal(err)
	}
	q.UpsertSession, q.DeliveryMode, q.ExternalMessageID = false, contracts.TriggerRun, "request"
	type result struct {
		receipt contracts.IngressReceipt
		err     error
	}
	done := make(chan result, 1)
	go func(m contracts.ExternalMessage) {
		receipt, err := ingress.Ingress(ctx, m)
		done <- result{receipt, err}
	}(q)
	for {
		var waiting bool
		if err := block.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks
            WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case out := <-done:
			t.Fatalf("ingress returned before lock release: %v", out.err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if _, err := catalog.Publish(ctx, q.Owner, q.AgentID, registry.Version{SystemPrompt: "v2"}, 1); err != nil {
		t.Fatal(err)
	}
	if err := block.Commit(); err != nil {
		t.Fatal(err)
	}
	out := <-done
	if out.err != nil {
		t.Fatal(out.err)
	}
	run, err := db.GetRun(ctx, q.Owner, out.receipt.RunID)
	if err != nil || run.AgentVersion != 2 {
		t.Fatalf("run admitted at version %d, want 2: %v", run.AgentVersion, err)
	}

	// A retry keeps its admission result. A fresh request with the old
	// execution profile must still fail instead of silently upgrading.
	q.EffectiveVersion = 1
	if replay, err := db.Ingress(ctx, q); err != nil || !replay.Duplicate || replay.RunID != run.ID {
		t.Fatalf("replay after publication: %v", err)
	}
	q.ExternalMessageID = "stale"
	if _, err := db.Ingress(ctx, q); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale execution profile: %v", err)
	}
}
