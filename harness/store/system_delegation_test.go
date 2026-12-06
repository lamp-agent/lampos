package store

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
)

func TestSystemDelegation(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db Repository
			var reg registry.Store
			switch backend {
			case "memory":
				m := NewMemory()
				db, reg = m, m.AgentRegistry()
			case "postgres":
				p, _ := isolatedDispatchPools(t)
				db, reg = p, p.AgentRegistry()
			}
			ctx := t.Context()
			o := api.Scope{TenantID: newID(), UserID: "owner"}
			dot, _, err := db.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			// Use a separate platform release per test.
			id := "sys.test-" + newID()
			spec := registry.Seed{Definition: registry.Definition{ID: id, Visibility: registry.PublicPlatform, Archetype: registry.TaskSpecialist},
				Version: registry.Version{SystemPrompt: "test specialist", DelegationContract: &api.DelegationContract{InputSchema: []byte(`{"type":"object"}`), OutputSchema: []byte(`{"type":"object"}`)}}}
			if err = reg.Seed(ctx, []registry.Seed{spec}); err != nil {
				t.Fatal("seed", err)
			}
			if _, err = db.OpenAgentSession(ctx, o, id, ""); err == nil {
				t.Fatal("direct specialist session opened")
			}
			if _, err = reg.Install(ctx, o, id, registry.InstallOptions{}); err == nil {
				t.Fatal("direct system binding created")
			}
			var children [2]harness.Session
			var parents [2]harness.Session
			var versions [2]registry.Version
			for i, ref := range []string{id + "@stable", id + "@v1"} {
				versions[i] = registry.Version{SystemPrompt: "delegate", HandoffAgentIDs: []string{ref}}
				business := "business-" + newID()
				_, err = reg.Create(ctx, o, registry.Definition{ID: business, Visibility: registry.Private, Archetype: registry.Companion}, versions[i])
				if err != nil {
					t.Fatal("mount", err)
				}
				parent, err := db.OpenAgentSession(ctx, o, business, "")
				if err != nil {
					t.Fatal(err)
				}
				source, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: dot.ID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
				if err != nil {
					t.Fatal(err)
				}
				parent.LastSeq = source.Seq
				child, err := harness.Spawn(parent, source, newID())
				if err != nil {
					t.Fatal(err)
				}
				child.AgentID = id
				child.AgentVersion = 1
				child.SpecialistVersion = i
				forged := child
				forged.SpecialistVersion = 1 - i
				if _, e := AuthorizeProposedSystemDelegation(ctx, db, reg, forged); e == nil {
					t.Fatal("ungranted proposal admitted")
				}
				if src, e := AuthorizeProposedSystemDelegation(ctx, db, reg, child); e != nil || src.ID != parent.ID {
					t.Fatal("proposal", e)
				}
				if e := db.CreateTask(ctx, forged); e == nil {
					t.Fatal("hand-off grant changed channel")
				}
				if err = db.CreateTask(ctx, child); err != nil {
					t.Fatal("spawn", err)
				}
				if got, err := AuthorizeSystemDelegation(ctx, db, reg, child); err != nil || got.ID != parent.ID {
					t.Fatal("source check", got, err)
				}
				forged = child
				forged.Owner.UserID = "another-user"
				if _, err = AuthorizeSystemDelegation(ctx, db, reg, forged); err == nil {
					t.Fatal("other user read child")
				}
				forged = child
				forged.SpawnedFromEventID = newID()
				if _, err = AuthorizeSystemDelegation(ctx, db, reg, forged); err == nil {
					t.Fatal("forged provenance")
				}
				children[i], parents[i] = child, parent
			}
			spec.Version.Version = 2
			spec.Version.SystemPrompt = "upgraded specialist"
			if err = reg.Seed(ctx, []registry.Seed{spec}); err != nil {
				t.Fatal("upgrade", err)
			}
			for i, want := range []int{2, 1} {
				got, err := db.Get(ctx, o, children[i].ID)
				if err != nil || got.AgentVersion != want || got.SpecialistVersion != i {
					t.Fatal("wrong session assignment", got, err)
				}
				if _, err = AuthorizeSystemDelegation(ctx, db, reg, children[i]); err != nil {
					t.Fatal("takeover", err)
				}
			}
			var completed string
			var completedChild harness.Session
			visibleInFleet := func(want bool) {
				t.Helper()
				if completed == "" {
					return
				}
				snap, e := db.(MissionReader).Mission(ctx, MissionQuery{Owner: o})
				if e != nil {
					t.Fatal(e)
				}
				found := false
				for _, row := range snap.Recent {
					if row.ID == completed {
						found = true
					}
				}
				if found != want {
					t.Fatalf("system child visibility in fleet was %v; want %v", found, want)
				}
			}
			if runs, ok := db.(RunStore); ok {
				// Complete a real single-child handoff and freeze its detail counters.
				child := children[1]
				child.ID = newID()
				r, err := runs.CreateChildRun(ctx, child, Run{ID: newID(), Owner: o, SessionID: child.ID, Input: []byte("{}")})
				if err != nil {
					t.Fatal(err)
				}
				claimed, err := runs.ClaimRun(ctx, "specialist-test", time.Minute)
				if err != nil || claimed == nil || claimed.ID != r.ID {
					t.Fatal(claimed, err)
				}
				if _, err = runs.CommitRunStep(ctx, *claimed, RunStep{Status: RunCompleted, Checkpoint: []byte("{}"), DelegatedDetailBytes: 5000, DelegatedSummaryChars: 80}); err != nil {
					t.Fatal(err)
				}
				trace, err := db.(RunTraceTreeStore).RunTraceNode(ctx, o, r.ID)
				if err != nil || trace.OffloadedArtifactBytes != 5000 || trace.ReturnedSummaryChars != 80 {
					t.Fatal("single child trace counters", trace, err)
				}
				completed = r.ID
				completedChild = child
				visibleInFleet(true)
			}
			denied := versions[0]
			denied.HandoffAgentIDs = nil
			if _, err = reg.Publish(ctx, o, parents[0].AgentID, denied); err != nil {
				t.Fatal(err)
			}
			if _, err = AuthorizeSystemDelegation(ctx, db, reg, children[0]); !errors.Is(err, api.ErrUnauthorizedForAgent) {
				t.Fatal("detached mount", err)
			}
			if _, err = db.(LineageStore).RewindSession(ctx, o, parents[1].ID, 0); err != nil {
				t.Fatal(err)
			}
			if _, err = AuthorizeSystemDelegation(ctx, db, reg, children[1]); !errors.Is(err, api.ErrUnauthorizedForAgent) {
				t.Fatal("discarded source", err)
			}
			visibleInFleet(false)
			if runs, ok := db.(RunStore); ok {
				if _, e := runs.CreateChildRun(ctx, completedChild, Run{ID: completed, Owner: o, SessionID: completedChild.ID, Input: []byte("{}")}); e == nil {
					t.Fatal("idempotent retry accepted an abandoned source")
				}
			}
			if err = db.ArchiveTask(ctx, o, children[1].ID); err != nil {
				t.Fatal(err)
			}
			archived, err := db.GetArchivedTask(ctx, o, children[1].ID)
			if err != nil || archived.AgentVersion != 1 {
				t.Fatal("archived pin", archived, err)
			}
			if arch, e := registry.ResolveSession(ctx, reg, o, id, archived.ID, 1); e != nil || arch.Version.Version != 1 {
				t.Fatal("archived registry projection", e)
			}
		})
	}
}

func TestSystemSwarmMissionAppScope(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db interface {
				ingressBackend
				MissionReader
				SwarmStore
			}
			var reg registry.Store
			if backend == "postgres" {
				p, _ := isolatedDispatchPools(t)
				db, reg = p, p.AgentRegistry()
				if _, err := p.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES('im','IM',decode(repeat('ac',32),'hex'),'["coordinator"]','ACTIVE')`); err != nil {
					t.Fatal(err)
				}
			} else {
				m := NewMemory()
				db, reg = m, m.AgentRegistry()
			}
			ctx := t.Context()
			o := api.Scope{TenantID: "app.im", UserID: "customer"}
			_, _, err := db.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			seeds, err := registry.Builtins()
			if err != nil {
				t.Fatal(err)
			}
			if err = reg.Seed(ctx, seeds); err != nil {
				t.Fatal(err)
			}
			const id = "sys.travel-planner"
			const coordinator = "coordinator"
			version := registry.Version{SystemPrompt: "delegate", HandoffAgentIDs: []string{id + "@v1"}}
			if _, err = reg.Create(ctx, o, registry.Definition{ID: coordinator, Visibility: registry.Private, Archetype: registry.Companion}, version); err != nil {
				t.Fatal(err)
			}
			receipt, err := db.Ingress(ctx, ExternalMessage{Owner: o, AppID: "im", AgentID: coordinator, ExternalSessionKey: "room", ExternalMessageID: "request", Text: "plan visit", UpsertSession: true, DeliveryMode: TriggerRun, Topology: "GROUP", Participant: api.Participant{ActorID: "a", ActorType: "HUMAN", DisplayName: "A"}})
			if err != nil {
				t.Fatal(err)
			}
			parent, err := db.Get(ctx, o, receipt.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			origins, err := db.History(ctx, o, parent.ID, 0, 1)
			if err != nil || len(origins) != 1 {
				t.Fatal(origins, err)
			}
			r, err := db.ClaimRun(ctx, "coordinator", time.Minute)
			if err != nil || r == nil || r.ID != receipt.RunID {
				t.Fatal(r, err)
			}
			child, err := harness.Spawn(parent, origins[0], newID())
			if err != nil {
				t.Fatal(err)
			}
			child.AgentID = id
			child.AgentVersion = 1
			child.SpecialistVersion = 1
			q := SwarmRequest{GroupID: newID(), ToolCallID: "planner", Policy: "ALL", TimeoutAt: time.Now().Add(time.Minute), Checkpoint: []byte(`{"phase":"MODEL_TURN_SAVED","agent_version":1}`), Children: []SwarmChild{
				{TaskKey: "plan", Session: child, MaxTokens: 200, Run: Run{ID: newID(), Owner: o, SessionID: child.ID, Input: []byte(`{"participant":{"actor_id":"a","display_name":"A","actor_type":"HUMAN"}}`)}},
			}}
			if err = db.StartSwarm(ctx, *r, q); err != nil {
				t.Fatal("start swarm with no direct binding or app grant for target", err)
			}
			view := MissionQuery{Owner: o, App: "im", Actor: "a", ActorType: "HUMAN", Room: "room", Allowed: []string{coordinator}}
			check := func(v MissionQuery, visible, parentVisible bool) {
				t.Helper()
				fleet, e := db.Mission(ctx, v)
				if e != nil {
					t.Fatal(e)
				}
				gotChild, gotMember, gotParent := false, false, false
				for _, entry := range fleet.Active {
					if entry.ID == q.Children[0].Run.ID {
						gotChild = true
					}
					if entry.ID == r.ID {
						gotParent = true
						for _, member := range entry.Swarm.Members {
							if member.Run == q.Children[0].Run.ID {
								gotMember = true
							}
						}
					}
				}
				if gotChild != visible || gotMember != visible || gotParent != parentVisible {
					t.Fatalf("fleet showed child=%v member=%v parent=%v, want %v/%v/%v", gotChild, gotMember, gotParent, visible, visible, parentVisible)
				}
			}
			check(view, true, true)
			other := view
			other.Actor = "b"
			check(other, false, false)
			other = view
			other.Room = "other"
			check(other, false, false)
			if _, err = reg.Publish(ctx, o, coordinator, registry.Version{SystemPrompt: "stop delegating"}); err != nil {
				t.Fatal(err)
			}
			check(view, false, true)
		})
	}
}
