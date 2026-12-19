package storetest

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type traceRepository interface {
	RunRepository
	contracts.RunTraceTreeStore
	contracts.ExternalIngress
}

func ExerciseTraceTreeParticipants(t *testing.T, db traceRepository, quarantine func(string)) {
	t.Helper()
	ctx := t.Context()

	o := api.Scope{TenantID: "app.trace-im", UserID: "shared"}
	actor := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
	rec, err := db.Ingress(ctx, contracts.ExternalMessage{AppID: "trace-im", Owner: o, AgentID: api.DefaultAgentID, ExternalSessionKey: "group", UpsertSession: true, ExternalMessageID: "first", Topology: "GROUP", DeliveryMode: contracts.TriggerRun, Text: "delegate", Participant: actor})
	if err != nil {
		t.Fatal(err)
	}
	room, err := db.Get(ctx, o, rec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	viewer := api.WithInitiatingParticipant(ctx, api.Participant{ActorID: actor.ActorID, ActorType: actor.ActorType})
	if _, err = db.TraceTree(ctx, o, rec.RunID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("missing actor", err)
	}
	for _, wrong := range []api.Participant{{ActorID: "bob", ActorType: "HUMAN"}, {ActorID: "alice", ActorType: "AGENT"}, {ActorID: "alice", ActorType: "INVALID"}, {ActorID: "alice"}} {
		if _, err = db.TraceTree(api.WithInitiatingParticipant(ctx, wrong), o, rec.RunID); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("invalid actor %v: %v", wrong, err)
		}
	}
	parent, err := db.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || parent == nil || parent.ID != rec.RunID {
		t.Fatal("claim", err)
	}
	add := func(p api.Participant) contracts.Run {
		t.Helper()
		child, err := harness.Spawn(room, rec.Event, contracts.NewID())
		if err != nil {
			t.Fatal(err)
		}
		input, _ := json.Marshal(map[string]any{"participant": p})
		row, err := db.CreateChildRun(contracts.WithRunFence(ctx, *parent), child, contracts.Run{Owner: o, SessionID: child.ID, Input: input})
		if err != nil {
			t.Fatal(err)
		}
		// Poison-pill records keep their input private. The authorization check
		// must still identify their speaker without loading the checkpoint.
		quarantine(row.ID)
		return row
	}
	child := add(actor)
	tree, err := db.TraceTree(viewer, o, rec.RunID)
	if err != nil || len(tree.Nodes) != 2 || tree.Nodes[1].RunID != child.ID || tree.Nodes[1].Status != string(contracts.RunQuarantined) {
		t.Fatalf("quarantined child: %+v %v", tree, err)
	}
	add(api.Participant{ActorID: actor.ActorID, ActorType: "AGENT"})
	tree, err = db.TraceTree(viewer, o, rec.RunID)
	if !errors.Is(err, api.ErrForbidden) || len(tree.Nodes) != 0 {
		t.Fatalf("foreign child exposed part of tree: %+v %v", tree, err)
	}
}
