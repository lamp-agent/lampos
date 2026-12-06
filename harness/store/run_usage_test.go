package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type usageRepository interface {
	runRepository
	RunUsageStore
	RunTraceTreeStore
}

func TestRecursiveUsageReceipts(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var repo usageRepository = NewMemory()
			peer := repo
			if backend == "postgres" {
				repo, peer = isolatedDispatchPools(t)
			}
			ctx := t.Context()
			owner := api.Scope{TenantID: newID(), UserID: "tree-owner"}
			_, room, err := repo.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			claim := func(id string) Run {
				t.Helper()
				r, err := repo.ClaimRun(ctx, "worker-"+id, time.Minute)
				if err != nil || r == nil || r.ID != id {
					t.Fatalf("claim %s: %v", id, err)
				}
				return *r
			}
			createChild := func(parent Run) Run {
				t.Helper()
				s, err := repo.Get(ctx, owner, parent.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				e, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, s.LastSeq)
				if err != nil {
					t.Fatal(err)
				}
				s.LastSeq = e.Seq
				child, err := harness.Spawn(s, e, newID())
				if err != nil {
					t.Fatal(err)
				}
				input := Run{ID: newID(), SessionID: child.ID, Owner: owner, Input: json.RawMessage("{}"), DelegationKind: "handoff", AllocatedTokenBudget: 128, ParentRunID: newID()}
				for _, db := range []usageRepository{repo, peer} {
					r, err := db.CreateChildRun(WithRunFence(ctx, parent), child, input)
					if err != nil || r.ParentRunID != parent.ID {
						t.Fatalf("admission or retry failed %v", err)
					}
				}
				return claim(input.ID)
			}
			r, err := repo.CreateRun(ctx, Run{Owner: owner, SessionID: room.ID, Input: json.RawMessage("{}"), ParentRunID: newID(), SelfUsage: api.RunUsage{InputTokens: 100000}})
			if err != nil || r.ParentRunID != "" || r.SelfUsage.InputTokens != 0 {
				t.Fatalf("forged metadata on admission %v", err)
			}
			root := claim(r.ID)
			child := createChild(root)
			grandchild := createChild(child)
			sibling := createChild(root)
			self := api.RunUsage{InputTokens: 101, CachedTokens: 3, OutputTokens: 7, CostMicros: 53}
			if err = repo.RecordRunUsage(ctx, root, "model", self); err != nil {
				t.Fatal(err)
			}
			if ok, e := repo.ClaimCostAnomaly(ctx, owner, root.ID); ok || e != nil {
				t.Fatal("nonterminal alert", e)
			}
			finished, err := repo.CommitRunStep(ctx, root, RunStep{Status: RunCompleted})
			if err != nil {
				t.Fatal(err)
			}
			if err = repo.RecordRunUsage(ctx, root, "stale", self); !errors.Is(err, ErrStaleLeaseFence) {
				t.Fatalf("stale receipt: %v", err)
			}
			if err = repo.RecordRunUsage(ctx, child, "invalid", api.RunUsage{CachedTokens: 1}); !errors.Is(err, api.ErrInvalid) {
				t.Fatal(err)
			}
			if err = repo.RecordRunUsage(ctx, child, "invalid", api.RunUsage{ChildRuns: 1}); !errors.Is(err, api.ErrInvalid) {
				t.Fatal(err)
			}
			// The leaf has room for this receipt, but its completed root already has
			// a nonzero cost. Overflow must roll back the leaf and release its digest.
			if err = repo.RecordRunUsage(ctx, grandchild, "receipt-0", api.RunUsage{CostMicros: math.MaxInt64}); !errors.Is(err, api.ErrInvalid) {
				t.Fatalf("ancestor overflow: %v", err)
			}
			// Three concurrent branches, two replicas, eight independent model receipts
			// per run. Both replicas race on each immutable operation digest.
			delta := api.RunUsage{InputTokens: 10, CachedTokens: 2, OutputTokens: 3, ToolCalls: 1, CostMicros: 7, VerifierCalls: 1, UnpricedCalls: 1}
			var wg sync.WaitGroup
			for _, worker := range []Run{child, grandchild, sibling} {
				for i := range 8 {
					for _, db := range []usageRepository{repo, peer} {
						wg.Add(1)
						go func() {
							defer wg.Done()
							if err := db.RecordRunUsage(ctx, worker, fmt.Sprintf("receipt-%d", i), delta); err != nil {
								t.Error(err)
							}
						}()
					}
				}
			}
			wg.Wait()
			if err = repo.RecordRunUsage(ctx, grandchild, "receipt-1", self); !errors.Is(err, api.ErrConflict) {
				t.Fatalf("conflicting replay %v", err)
			}
			tree, err := peer.TraceTree(ctx, owner, root.ID)
			if err != nil || tree.RootRunID != root.ID || len(tree.Nodes) != 4 {
				t.Fatalf("missing tree %v: %v", tree, err)
			}
			want := api.RunUsage{InputTokens: 341, CachedTokens: 51, OutputTokens: 79, ToolCalls: 24, CostMicros: 221, ChildRuns: 3, VerifierCalls: 24, UnpricedCalls: 24}
			n := tree.Nodes[0]
			if n.SelfUsage != self || n.SubtreeUsage != want || !n.UpdatedAt.Equal(finished.UpdatedAt) || n.AgentID != room.AgentID || n.AgentVersion != room.AgentVersion {
				t.Fatalf("root: %+v", n)
			}
			current, err := repo.RunTraceNode(ctx, owner, root.ID)
			if err != nil || current != n {
				t.Fatalf("node: %+v %v", current, err)
			}
			persisted, err := repo.GetRun(ctx, owner, root.ID)
			if err != nil || persisted.SubtreeUsage != want || persisted.SelfUsage != self {
				t.Fatalf("persisted usage %+v %v", persisted.SubtreeUsage, err)
			}
			tree, err = repo.TraceTree(ctx, owner, child.ID)
			if err != nil || len(tree.Nodes) != 2 || tree.Nodes[1].RunID != grandchild.ID || tree.Nodes[0].ParentRunID != root.ID || tree.Nodes[0].AllocatedTokenBudget != 128 ||
				tree.Nodes[0].SubtreeUsage.ChildRuns != 1 || tree.Nodes[0].SubtreeUsage.InputTokens != 160 || tree.Nodes[0].SelfUsage.InputTokens != 80 {
				t.Fatalf("child subtree: %+v %v", tree, err)
			}
			for _, other := range []api.Scope{{TenantID: newID(), UserID: owner.UserID}, {TenantID: owner.TenantID, UserID: "different"}} {
				if _, e := repo.TraceTree(ctx, other, root.ID); !errors.Is(e, ErrNotFound) {
					t.Fatalf("foreign tree: %v", e)
				}
				if _, e := repo.RunTraceNode(ctx, other, root.ID); !errors.Is(e, ErrNotFound) {
					t.Fatalf("foreign node: %v", e)
				}
				if ok, _ := repo.ClaimCostAnomaly(ctx, other, root.ID); ok {
					t.Fatal("foreign alert")
				}
			}
			var won atomic.Int32
			for _, db := range []usageRepository{repo, peer, repo, peer} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ok, err := db.ClaimCostAnomaly(ctx, owner, root.ID)
					if err != nil {
						t.Error(err)
					}
					if ok {
						won.Add(1)
					}
				}()
			}
			wg.Wait()
			if won.Load() != 1 {
				t.Fatalf("won alert %d times", won.Load())
			}
		})
	}
}
func TestTraceTreeRequiresOriginalParticipantOnEveryNode(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db usageRepository = NewMemory()
			if backend == "postgres" {
				p, _ := isolatedDispatchPools(t)
				if _, err := p.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
 VALUES('trace-im','IM',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE')`); err != nil {
					t.Fatal(err)
				}
				db = p
			}
			ctx := t.Context()
			o := api.Scope{TenantID: "app.trace-im", UserID: "shared"}
			actor := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
			rec, err := db.(ExternalIngress).Ingress(ctx, ExternalMessage{AppID: "trace-im", Owner: o, AgentID: api.DefaultAgentID, ExternalSessionKey: "group", UpsertSession: true, ExternalMessageID: "first", Topology: "GROUP", DeliveryMode: TriggerRun, Text: "delegate", Participant: actor})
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
			add := func(p api.Participant) Run {
				t.Helper()
				child, err := harness.Spawn(room, rec.event, newID())
				if err != nil {
					t.Fatal(err)
				}
				input, _ := json.Marshal(map[string]any{"participant": p})
				row, err := db.CreateChildRun(WithRunFence(ctx, *parent), child, Run{Owner: o, SessionID: child.ID, Input: input})
				if err != nil {
					t.Fatal(err)
				}
				// Poison-pill records keep their input private. The authorization check
				// must still identify their speaker without loading the checkpoint.
				switch d := db.(type) {
				case *Memory:
					d.mu.Lock()
					r := d.runs[row.ID]
					r.Status = RunQuarantined
					d.runs[row.ID] = r
					d.mu.Unlock()
				case *Postgres:
					if _, err = d.db.ExecContext(ctx, "UPDATE agent_runs SET status='QUARANTINED_POISON_PILL' WHERE id=$1", row.ID); err != nil {
						t.Fatal(err)
					}
				}
				return row
			}
			child := add(actor)
			tree, err := db.TraceTree(viewer, o, rec.RunID)
			if err != nil || len(tree.Nodes) != 2 || tree.Nodes[1].RunID != child.ID || tree.Nodes[1].Status != string(RunQuarantined) {
				t.Fatalf("quarantined child: %+v %v", tree, err)
			}
			add(api.Participant{ActorID: actor.ActorID, ActorType: "AGENT"})
			tree, err = db.TraceTree(viewer, o, rec.RunID)
			if !errors.Is(err, api.ErrForbidden) || len(tree.Nodes) != 0 {
				t.Fatalf("foreign child exposed part of tree: %+v %v", tree, err)
			}
		})
	}
}
