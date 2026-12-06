package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

type hookedResourceRead struct {
	*artifacts.Repository
	hook func([]byte)
}

func (r hookedResourceRead) BytesRange(ctx context.Context, o api.Scope, sid, id string, off, n int64) ([]byte, error) {
	data, err := r.Repository.BytesRange(ctx, o, sid, id, off, n)
	if err == nil && off == 0 {
		r.hook(data)
	}
	return data, err
}

func bindResourceTask(t *testing.T, s *service, c interop.Caller, run store.Run) interop.Task {
	t.Helper()
	out, err := s.bindInterop(t.Context(), c, interop.Request{Action: interop.Submit, Text: "fixture", SessionID: run.SessionID}, func(interop.Request, string) (interop.Reply, error) {
		return interop.Reply{Task: interop.Task{SessionID: run.SessionID, RunID: run.ID, Status: string(run.Status)}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out.Task
}

func TestInteropResourceBusinessActorFences(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	o := api.Scope{TenantID: "app.chat", UserID: "shared"}
	app := tenantApp{appPolicy: appPolicy{ID: "chat", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}}
	s := &service{roles: Roles{Harness: true}, repo: db, runs: db, tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{"chat": app}}}
	caller := func(id string) interop.Caller {
		return interop.Caller{Owner: o, AgentID: api.DefaultAgentID, Protocol: "mcp", AppID: "chat", ActorID: id, ActorType: "HUMAN"}
	}
	admit := func(c interop.Caller) *store.Run {
		t.Helper()
		p := api.Participant{ActorID: c.ActorID, ActorType: c.ActorType, DisplayName: c.ActorID}
		receipt, err := db.Ingress(ctx, store.ExternalMessage{AppID: c.AppID, Owner: o, Participant: p, AgentID: c.AgentID,
			ExternalSessionKey: "design", ExternalMessageID: newUUID(), UpsertSession: true, Topology: "GROUP", DeliveryMode: store.TriggerRun, Text: "hello"})
		if err != nil {
			t.Fatal(err)
		}
		run, err := db.ClaimRun(ctx, "actor-worker", time.Minute)
		if err != nil || run == nil || run.ID != receipt.RunID {
			t.Fatal("claim", err)
		}
		return run
	}
	sam, pat := caller("sam"), caller("pat")
	a := admit(sam)
	room, err := db.Get(ctx, o, a.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	id := newUUID()
	actor := canvas.Actor{Type: canvas.Agent, ID: room.AgentID, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: a.ID, WorkerID: a.LeaseOwner, LeaseEpoch: a.LeaseEpoch}
	if _, err = db.WriteCanvas(ctx, o, room.ID, actor, canvas.Edit{Action: "create", CanvasID: id, OperationID: newUUID(), Title: "Design", Kind: "html", Content: "<div>first</div>"}); err != nil {
		t.Fatal(err)
	}
	first, err := db.CommitRunStep(ctx, *a, store.RunStep{Status: store.RunCompleted})
	if err != nil {
		t.Fatal(err)
	}
	task := bindResourceTask(t, s, sam, first)
	b := admit(pat)
	if a.SessionID != b.SessionID {
		t.Fatal("fixture did not share the room")
	}
	last, err := db.CommitRunStep(ctx, *b, store.RunStep{Status: store.RunCompleted})
	if err != nil {
		t.Fatal(err)
	}
	bindResourceTask(t, s, pat, last)
	q := interop.Request{Action: interop.Read, URI: interopCanvasPrefix + room.ID + "/canvases/" + id}
	if ok, err := s.interopResources(ctx, sam, q); err != nil || len(ok.Resources) != 1 || ok.Resources[0].MIME != "text/html" {
		t.Fatalf("creator cannot read: %v", err)
	}
	if _, err = s.interopResources(ctx, pat, q); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("another task author saw a peer's resource: %v", err)
	}
	if _, err = s.interopOutputs(ctx, pat, task); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("actor did not fence another member's task: %v", err)
	}
	sam.ActorType = "AGENT"
	if _, err = s.interopResources(ctx, sam, q); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("actor type change reused a human binding: %v", err)
	}
}

func TestInteropResourceRunScopeAndRewind(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	o := api.Scope{TenantID: "reports", UserID: "editor"}
	_, room, err := db.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	objects := artifacts.NewMemoryWithSessions(db)
	s := &service{roles: Roles{Harness: true}, repo: db, runs: db, artifacts: objects}
	c := interop.Caller{Owner: o, AgentID: room.AgentID, Protocol: "mcp"}
	sid := room.ID
	claim := func() *store.Run {
		t.Helper()
		r, e := db.CreateRun(ctx, store.Run{Owner: o, SessionID: sid, Input: json.RawMessage("{}")})
		if e != nil {
			t.Fatal(e)
		}
		got, e := db.ClaimRun(ctx, "worker", time.Minute)
		if e != nil || got == nil || got.ID != r.ID {
			t.Fatal("claim", e)
		}
		return got
	}
	prior := claim()
	oldID := newUUID()
	create := func(run *store.Run, id, text string) {
		t.Helper()
		actor := canvas.Actor{Type: canvas.Agent, ID: room.AgentID, AgentID: room.AgentID, AgentVersion: room.AgentVersion, RunID: run.ID, WorkerID: run.LeaseOwner, LeaseEpoch: run.LeaseEpoch}
		_, e := db.WriteCanvas(ctx, o, sid, actor, canvas.Edit{Action: "create", CanvasID: id, OperationID: newUUID(), Title: "Draft", Kind: "markdown", Content: text})
		if e != nil {
			t.Fatal(e)
		}
	}
	create(prior, oldID, "prior run")
	if _, err = db.CommitRunStep(ctx, *prior, store.RunStep{Status: store.RunCompleted}); err != nil {
		t.Fatal(err)
	}
	r := claim()
	for range store.MaxPageSize {
		if err = db.AppendRunEvent(ctx, *r, store.RunEvent{Type: "tool.result", Data: json.RawMessage("{}")}); err != nil {
			t.Fatal(err)
		}
	}
	id := newUUID()
	create(r, id, "initial")
	body := bytes.Repeat([]byte{0, 0xff, 1, 2, 0x42}, 63000)
	ref, err := objects.Put(ctx, o, sid, "image/png", body)
	if err != nil {
		t.Fatal(err)
	}
	upload, err := objects.Put(ctx, o, sid, "application/pdf", []byte("manually uploaded"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := db.Get(ctx, o, sid)
	if err != nil {
		t.Fatal(err)
	}
	eventID := newUUID()
	// The first receipt has only an untrusted nested tool result. The second
	// has a trusted marker but doesn't bind to the canonical event. Neither
	// may export a previously uploaded file.
	receipt := func(eventID, artifactID string) store.RunEvent {
		data, e := json.Marshal(map[string]any{"session_id": sid, "event_id": eventID, "output_seq": current.LastSeq + 1, "output_artifact": artifactID,
			"result": map[string]any{"status": "ARTIFACT", "artifact_uri": upload.URI, "output_artifact": upload.ID}})
		if e != nil {
			t.Fatal(e)
		}
		return store.RunEvent{Type: "tool.result", Data: data}
	}
	finished, err := db.CommitRunStep(ctx, *r, store.RunStep{
		Status: store.RunCompleted, ExpectedHead: current.LastSeq,
		Events: []harness.SessionEvent{{ID: eventID, Role: api.Tool, Modality: api.ToolUse, Tool: json.RawMessage("{}")}},
		Stream: []store.RunEvent{receipt(eventID, ""), receipt(newUUID(), upload.ID), receipt(eventID, ref.ID), receipt(eventID, ref.ID)},
	})
	if err != nil {
		t.Fatal(err)
	}
	list := func(want int) {
		t.Helper()
		out, e := s.interopResources(ctx, c, interop.Request{Action: interop.List})
		if e != nil || len(out.Resources) != want {
			t.Fatalf("list: got %d, want %d: %v", len(out.Resources), want, e)
		}
		for _, item := range out.Resources {
			if item.Data != nil || item.SessionID != sid || item.Name == "" {
				t.Fatal("unscoped metadata or resource body leaked into list")
			}
		}
	}
	list(0)
	task := bindResourceTask(t, s, c, finished)
	list(3)
	taskCaller := c
	taskCaller.Protocol = "a2a"
	set, err := s.interopOutputs(ctx, taskCaller, task)
	canvasURI := interopCanvasPrefix + sid + "/canvases/" + id
	artifactURI := interopArtifactPrefix + ref.ID
	if err != nil || len(set) != 2 || set[0].URI != canvasURI || set[1].URI != artifactURI || set[0].Data != nil || set[1].Data != nil {
		t.Fatalf("wrong task output set: %+v, %v", set, err)
	}
	if _, err = db.WriteCanvas(ctx, o, sid, canvas.Actor{Type: canvas.User, ID: o.UserID, AgentID: room.AgentID, AgentVersion: room.AgentVersion}, canvas.Edit{Action: "update", CanvasID: id, OperationID: newUUID(), BaseRevision: 1, Content: "edited"}); err != nil {
		t.Fatal(err)
	}
	for uri, want := range map[string][]byte{canvasURI: []byte("edited"), artifactURI: body} {
		out, e := s.interopResources(ctx, c, interop.Request{Action: interop.Read, URI: uri})
		if e != nil || len(out.Resources) != 1 || out.Resources[0].URI != uri || !bytes.Equal(out.Resources[0].Data, want) {
			t.Fatalf("read %s: %v", uri, e)
		}
	}
	for _, uri := range []string{interopArtifactPrefix + upload.ID, canvasURI + "?revision=1", artifactURI + "#copy", strings.Replace(canvasURI, "/canvases/", "/%63anvases/", 1), strings.ToUpper(artifactURI)} {
		if _, e := s.interopResources(ctx, c, interop.Request{Action: interop.Read, URI: uri}); e == nil {
			t.Fatalf("accepted %q", uri)
		}
	}
	foreign := c
	foreign.Owner.TenantID = "other"
	otherAgent := c
	otherAgent.AgentID = "deep-researcher"
	for _, wrong := range []interop.Caller{foreign, otherAgent} {
		if _, e := s.interopResources(ctx, wrong, interop.Request{Action: interop.Read, URI: artifactURI}); !errors.Is(e, fs.ErrNotExist) {
			t.Fatalf("foreign resource was not hidden: %v", e)
		}
		if _, e := s.interopOutputs(ctx, wrong, task); e == nil {
			t.Fatal("foreign task output was not hidden")
		}
	}
	read := interop.Request{Action: interop.Read, URI: artifactURI}
	s.artifacts = hookedResourceRead{objects, func(data []byte) { data[0] ^= 1 }}
	if out, e := s.interopResources(ctx, c, read); !errors.Is(e, api.ErrConflict) || len(out.Resources) != 0 {
		t.Fatalf("mismatched digest was not rejected: %v", e)
	}
	s.artifacts = hookedResourceRead{objects, func([]byte) {
		if _, e := db.RewindSession(ctx, o, sid, 1); e != nil {
			t.Fatal(e)
		}
	}}
	if out, e := s.interopResources(ctx, c, read); !errors.Is(e, fs.ErrNotExist) || len(out.Resources) != 0 {
		t.Fatalf("artifact was visible after a mid-read rewind: %v", e)
	}
	s.artifacts = objects
	list(1)
	if _, e := s.interopResources(ctx, c, interop.Request{Action: interop.Read, URI: artifactURI}); !errors.Is(e, fs.ErrNotExist) {
		t.Fatalf("stale receipt accepted after rewind: %v", e)
	}
	if got, e := s.interopOutputs(ctx, taskCaller, task); e != nil || len(got) != 0 {
		t.Fatalf("rewound task receipts: %v, %v", got, e)
	}
}
