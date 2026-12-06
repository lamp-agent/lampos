package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestPostgresToolCardResultScopeAndAmbiguity(t *testing.T) {
	writer, reader := isolatedDispatchPools(t)
	ctx := t.Context()
	owner := api.Scope{TenantID: "card-result", UserID: newID()}
	_, s, err := writer.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := writer.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := writer.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil || claim.ID != r.ID {
		t.Fatal("claim", err)
	}
	data := json.RawMessage(`{"call_id":"call_report","tool_name":"analytics","result":{"report":"presentation only"}}`)
	appendResult := func() {
		t.Helper()
		if err := writer.AppendRunEvent(ctx, *claim, RunEvent{Type: "tool.result", Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	appendResult()
	got, err := reader.ToolCardResult(ctx, owner, s.ID, r.ID, "call_report")
	if err != nil || !bytes.Contains(got, []byte("presentation only")) {
		t.Fatal("receipt", err)
	}
	for _, other := range []api.Scope{{TenantID: "another", UserID: owner.UserID}, {TenantID: owner.TenantID, UserID: "another"}} {
		if got, err := reader.ToolCardResult(ctx, other, s.ID, r.ID, "call_report"); !errors.Is(err, ErrNotFound) || len(got) != 0 {
			t.Fatal("foreign owner read result", err)
		}
	}
	if _, err = reader.ToolCardResult(ctx, owner, newID(), r.ID, "call_report"); !errors.Is(err, ErrNotFound) {
		t.Fatal("wrong session", err)
	}
	if _, err = reader.ToolCardResult(ctx, owner, s.ID, newID(), "call_report"); !errors.Is(err, ErrNotFound) {
		t.Fatal("wrong run", err)
	}
	appendResult()
	if _, err = reader.ToolCardResult(ctx, owner, s.ID, r.ID, "call_report"); !errors.Is(err, api.ErrConflict) {
		t.Fatal("ambiguous receipt", err)
	}
}
