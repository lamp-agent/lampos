package store

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestSharedRoomResourceRequiresItsAuthenticatedParticipant(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db ingressBackend
			if backend == "postgres" {
				p, _ := isolatedDispatchPools(t)
				if _, err := p.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES('test-im','IM',decode(repeat('ac',32),'hex'),'["dot-default"]','ACTIVE')`); err != nil {
					t.Fatal(err)
				}
				db = p
			} else {
				db = NewMemory()
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: "app.test-im", UserID: "shared"}
			alice := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
			bob := api.Participant{ActorID: "bob", ActorType: "HUMAN", DisplayName: "Bob"}
			add := func(room string, actor api.Participant) string {
				t.Helper()
				got, err := db.Ingress(ctx, ExternalMessage{AppID: "test-im", Owner: owner, ExternalSessionKey: room, UpsertSession: true, AgentID: api.DefaultAgentID, ExternalMessageID: "first", Topology: "GROUP", DeliveryMode: IngestOnly, Text: "joined", Participant: actor})
				if err != nil {
					t.Fatal(err)
				}
				return got.SessionID
			}
			id := add("first", alice)
			add("second", bob)
			room, err := db.Get(ctx, owner, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, alice), db, room); err != nil {
				t.Fatal("room member rejected", err)
			}
			for _, p := range []api.Participant{bob, {ActorID: alice.ActorID, ActorType: "AGENT"}, {}} {
				if err := AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, p), db, room); !errors.Is(err, api.ErrForbidden) {
					t.Fatal("room participant boundary", err)
				}
			}
			export := db.(evalDocumentReader)
			if _, err := export.EvalDocumentStateAt(api.WithInitiatingParticipant(ctx, alice), owner, id, 1, room.LineageRevision); err != nil {
				t.Fatal("room member export rejected", err)
			}
			for _, p := range []api.Participant{bob, {ActorID: alice.ActorID, ActorType: "AGENT"}, {}} {
				if _, err := export.EvalDocumentStateAt(api.WithInitiatingParticipant(ctx, p), owner, id, 1, room.LineageRevision); !errors.Is(err, api.ErrForbidden) {
					t.Fatal("room export participant boundary", err)
				}
			}
		})
	}
}
