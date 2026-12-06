package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

func TestPostgresDrillToolJournalFencesOwnerAndTakeover(t *testing.T) {
	db, rescuer := isolatedDispatchPools(t)
	owner := api.Scope{TenantID: "drill_ledger", UserID: "drill_operator"}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	_, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := db.CreateRun(ctx, Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage("{\"Text\":\"fixture\"}")})
	if err != nil {
		t.Fatal(err)
	}
	first, err := db.ClaimRun(ctx, "first", time.Minute)
	if err != nil || first == nil {
		t.Fatalf("claim: %v", err)
	}
	receipt := traffic.ToolReceipt{Compartment: comp, RunID: run.ID, SessionID: session.ID, OperationID: api.ToolIdempotencyKey(run.ID, 1, "tool"), ToolName: "mutate_real_order", Arguments: json.RawMessage("{\"id\":\"sample\"}"), Result: json.RawMessage("{\"accepted\":true}")}
	if prior, err := db.LookupDrillTool(ctx, receipt, first); err != nil || prior != nil {
		t.Fatalf("preflight lookup: %q %v", prior, err)
	}
	out, err := db.RecordDrillTool(ctx, receipt, first)
	if err != nil || string(out) != "{\"accepted\":true}" {
		t.Fatalf("record %q %v", out, err)
	}
	if err = db.ReleaseRunLease(ctx, *first); err != nil {
		t.Fatal(err)
	}
	active, err := rescuer.ClaimRun(ctx, "second", time.Minute)
	if err != nil || active == nil {
		t.Fatal("takeover", err)
	}
	if _, err = db.RecordDrillTool(ctx, receipt, first); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatalf("retired writer: %v", err)
	}
	if prior, err := rescuer.LookupDrillTool(ctx, receipt, active); err != nil || string(prior) != `{"accepted":true}` {
		t.Fatalf("memo lookup: %q %v", prior, err)
	}
	receipt.Result = json.RawMessage("{\"accepted\":false}")
	out, err = rescuer.RecordDrillTool(ctx, receipt, active)
	if err != nil || string(out) != "{\"accepted\":true}" {
		t.Fatalf("replay %q %v", out, err)
	}
	receipt.Arguments = json.RawMessage("{\"id\":\"other\"}")
	if _, err = rescuer.RecordDrillTool(ctx, receipt, active); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("key reuse: %v", err)
	}
	rows, err := rescuer.DrillToolCalls(ctx, owner, session.ID)
	if err != nil || len(rows) != 1 || rows[0].ToolName != receipt.ToolName || rows[0].RecordedAt.IsZero() {
		t.Fatalf("inspection %+v %v", rows, err)
	}
	if _, err = rescuer.DrillToolCalls(ctx, api.Scope{TenantID: "live", UserID: "user"}, session.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("forged live scope", err)
	}
}
