package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
)

type missionBackend interface {
	ingressBackend
	MissionReader
}

func TestMissionOwnerFleetProjection(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db missionBackend
			if backend == "memory" {
				db = NewMemory()
			} else {
				p, _ := isolatedDispatchPools(t)
				if _, e := p.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES('im','IM',decode(repeat('ac',32),'hex'),'["dot-default"]','ACTIVE')`); e != nil {
					t.Fatal(e)
				}
				db = p
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: "owner", UserID: "shared"}
			dot, _, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				s, e := harness.Manual(dot, newID(), harness.Task)
				if e != nil {
					t.Fatal(e)
				}
				if e = db.CreateTask(ctx, s); e != nil {
					t.Fatal(e)
				}
				if _, e = db.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: json.RawMessage("{}"), Overrides: json.RawMessage(`{"max_run_tokens":1000}`)}); e != nil {
					t.Fatal(e)
				}
			}
			// Capture all three independent live leases before parking either call.
			var live []Run
			for i := 0; i < 3; i++ {
				r, e := db.ClaimRun(ctx, fmt.Sprintf("worker-%d", i), time.Minute)
				if e != nil || r == nil {
					t.Fatal("claim", i, e)
				}
				live = append(live, *r)
			}
			appendUsage := func(event, data string) {
				t.Helper()
				if e := db.AppendRunEvent(ctx, live[2], RunEvent{Type: event, Data: json.RawMessage(data)}); e != nil {
					t.Fatal(e)
				}
			}
			appendUsage("model.started", "{}")
			appendUsage("model.usage", `{"usage":{"InputTokens":3,"OutputTokens":2}}`)
			appendUsage("model.usage", `{"usage":{"InputTokens":3,"OutputTokens":3}}`)
			appendUsage("model.started", "{}")
			appendUsage("model.usage", `{"usage":{"InputTokens":4,"OutputTokens":5}}`)
			ledger, err := plan.Replace(nil, live[2].SessionID, live[2].ID, plan.Write{Goal: "Two tasks", Items: []plan.WriteItem{{ID: "read", Title: "Read", Status: "completed"}, {ID: "write", Title: "Write"}}})
			if err != nil {
				t.Fatal(err)
			}
			cp := rewind.Checkpoint{ID: newID(), SessionID: live[2].SessionID, RunID: live[2].ID, StepNo: 1, Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: live[2].SessionID, ManifestDigest: strings.Repeat("a", 64), FilesChangedCount: 2, LinesAdded: 9, LinesDeleted: 1, AddedPaths: []string{"one", "two"}}
			if _, err = db.CommitRunStep(ctx, live[2], RunStep{Status: RunRunning, Plan: ledger, WorkspaceCheckpoint: &cp}); err != nil {
				t.Fatal(err)
			}
			for i, status := range []RunStatus{RunWaitingApproval, RunWaitingUserInput} {
				inter := Interaction{InteractionID: newID(), Kind: InteractionAsk, CallID: "ask", ToolName: "ask_user", Question: Question{Question: "Which color?", AllowFreeform: true}}
				if i == 0 {
					inter.Kind = InteractionHITL
					inter.AllowedDecisions = []string{Approve, Reject}
				}
				payload, _ := json.Marshal(map[string]any{"interaction": inter, "secret": "private-checkpoint"})
				if _, e := db.CommitRunStep(ctx, live[i], RunStep{Status: status, Checkpoint: payload}); e != nil {
					t.Fatal(e)
				}
			}
			q := MissionQuery{Owner: owner, MaxRunTokens: 2000}
			out, e := db.Mission(ctx, q)
			if e != nil || len(out.Active) != 3 || len(out.Inbox) != 2 || out.Active[2].Used != 15 || out.Active[2].Quota != 1000 || out.Active[2].Plan != (MissionProgress{Revision: 1, Completed: 1, Total: 2}) || out.Active[2].Diff != (MissionDiff{Checkpoints: 1, Files: 2, Added: 9, Deleted: 1}) {
				t.Fatal("fleet", out, e)
			}
			raw, _ := json.Marshal(out)
			if strings.Contains(string(raw), "private-checkpoint") {
				t.Fatal("checkpoint exposed")
			}
			stable, e := db.Mission(ctx, q)
			if e != nil || stable.Cursor != out.Cursor {
				t.Fatal("unstable snapshot", e)
			}
			aq := MissionQuery{Owner: api.Scope{TenantID: "other", UserID: owner.UserID}}
			actual, e := db.Mission(ctx, aq)
			if e != nil || len(actual.Active) != 0 || actual.Cursor == out.Cursor {
				t.Fatal("foreign tenant", actual, e)
			}
			// Add one full page and walk the stable creation keyset without losing the waiting items.
			for range MissionPageSize {
				if _, e = db.CreateRun(ctx, Run{Owner: owner, SessionID: live[0].SessionID, Input: json.RawMessage("{}")}); e != nil {
					t.Fatal(e)
				}
			}
			out, e = db.Mission(ctx, q)
			if e != nil || len(out.Active) != MissionPageSize || out.Next == "" || len(out.Inbox) != 2 {
				t.Fatal("first page", out, e)
			}
			seen := map[string]bool{}
			for _, r := range out.Active {
				seen[r.ID] = true
			}
			q.Page = out.Next
			out, e = db.Mission(ctx, q)
			if e != nil || len(out.Active) != 3 || out.Next != "" {
				t.Fatal("last page", out, e)
			}
			for _, r := range out.Active {
				if seen[r.ID] {
					t.Fatal("duplicate on next page")
				}
			}
			q = MissionQuery{Owner: api.Scope{TenantID: "app.im", UserID: owner.UserID}, App: "im", Actor: "sam", ActorType: "HUMAN", Room: "room-a", Allowed: []string{api.DefaultAgentID}}
			var id string
			for i, p := range []struct{ room, actor string }{{"room-a", "sam"}, {"room-a", "pat"}, {"room-b", "sam"}} {
				receipt, err := db.Ingress(ctx, ExternalMessage{Owner: q.Owner, AppID: "im", AgentID: api.DefaultAgentID, ExternalSessionKey: p.room, ExternalMessageID: fmt.Sprint(i),
					Topology: "GROUP", DeliveryMode: TriggerRun, UpsertSession: true, Text: "do work", Participant: api.Participant{ActorID: p.actor, ActorType: "HUMAN", DisplayName: p.actor}})
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 {
					id = receipt.RunID
				}
			}
			actual, e = db.Mission(ctx, q)
			if e != nil || len(actual.Active) != 1 || actual.Active[0].ID != id {
				t.Fatal("app room/actor", actual, e)
			}
			if db, ok := db.(*postgresFixture); ok {
				if _, e = db.db.Exec(`UPDATE tenant_apps SET allowed_agent_ids='["research"]' WHERE id='im'`); e != nil {
					t.Fatal(e)
				}
				revoked, e := db.Mission(ctx, q)
				if e != nil || len(revoked.Active) != 0 {
					t.Fatal("stale policy", revoked, e)
				}
			}
			q.Allowed = nil
			actual, e = db.Mission(ctx, q)
			if e != nil || len(actual.Active) != 0 {
				t.Fatal("unauthorized agent", actual, e)
			}
		})
	}
}
