package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// SwarmFixture supplies fresh state for each barrier scenario. Only SQL
// budget jobs have an enqueue timestamp to move across a clock correction.
type SwarmFixture struct {
	Repo interface {
		RunRepository
		contracts.RunTraceStore
		contracts.RunTraceTreeStore
		contracts.LineageStore
		contracts.SwarmStore
		contracts.SwarmBudgetStore
		ExpireSwarms(context.Context, int) (int, error)
	}
	Catalog      registry.Store
	SetDeadline  func(groupID string, deadline time.Time)
	RegressJoin  func(groupID string, want int) map[int]bool
	ShiftEnqueue func(groupID string)
}

type swarmResult struct {
	Status  string `json:"status"`
	Members []struct {
		TaskKey   string `json:"task_key"`
		RunID     string `json:"child_run_id"`
		Summary   string `json:"summary_text"`
		DetailURI string `json:"detail_artifact_uri"`
	} `json:"members"`
}

func ExerciseSwarmBarrier(t *testing.T, open func(*testing.T) SwarmFixture) {
	t.Helper()
	const reportURI = "artifact://bbc67970-a2c0-8dd9-8111-48423c9d1f7a"
	for _, scenario := range []string{"all", "quorum", "timeout", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := open(t)
			repo, catalog := fixture.Repo, fixture.Catalog
			seeds, err := registry.Builtins()
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if err = catalog.Seed(ctx, seeds); err != nil {
				t.Fatal(err)
			}
			o := api.Scope{TenantID: contracts.NewID(), UserID: "person"}
			dot, room, err := repo.EnsureDot(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = catalog.Install(ctx, o, "computer-operator", registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			origin, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: contracts.NewID(), Owner: o, DotID: dot.ID, SessionID: room.ID, Role: api.User, Modality: api.Text, Text: "research"}, 0)
			if err != nil {
				t.Fatal(err)
			}
			rejectedOrigin := contracts.NewID()
			if scenario == "all" {
				// Submit a real local ID from a previous branch as the last
				// child's evidence, after a new event has sealed that branch.
				hidden := harness.SessionEvent{ID: rejectedOrigin, Owner: o, DotID: dot.ID, SessionID: room.ID, Role: api.User, Modality: api.Text, Text: "abandoned request"}
				saved, err := repo.AppendEvent(ctx, hidden, origin.Seq)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := repo.RewindSession(ctx, o, room.ID, origin.Seq); err != nil {
					t.Fatal(err)
				}
				replacement := hidden
				replacement.ID, replacement.Text = contracts.NewID(), "current request"
				if _, err := repo.AppendEvent(ctx, replacement, saved.Seq); err != nil {
					t.Fatal(err)
				}
			}
			room, err = repo.Get(ctx, o, room.ID)
			if err != nil {
				t.Fatal(err)
			}
			pr, err := repo.CreateRun(ctx, contracts.Run{Owner: o, SessionID: room.ID, Input: json.RawMessage("{}")})
			if err != nil {
				t.Fatal(err)
			}
			parent, err := repo.ClaimRun(ctx, "parent-worker", time.Minute)
			if err != nil || parent == nil {
				t.Fatal(err)
			}
			q := contracts.SwarmRequest{GroupID: contracts.NewID(), ToolCallID: "research-task", Policy: "ALL", TimeoutAt: time.Now().Add(time.Minute), Checkpoint: json.RawMessage(fmt.Sprintf(`{"phase":"MODEL_TURN_SAVED","agent_version":%d}`, room.AgentVersion))}
			for i := 0; i < 5; i++ {
				s, err := harness.Spawn(room, origin, contracts.NewID())
				if err != nil {
					t.Fatal(err)
				}
				s.AgentID = "computer-operator"
				cSnap, e := catalog.Resolve(ctx, o, s.AgentID, 0)
				if e != nil {
					t.Fatal(e)
				}
				s.AgentVersion = cSnap.Version.Version
				s.DelegationCeiling = `{"computer_access":false}`
				q.Children = append(q.Children, contracts.SwarmChild{TaskKey: fmt.Sprint(i), Session: s, Run: contracts.Run{ID: contracts.NewID(), Owner: o, SessionID: s.ID, Input: json.RawMessage("{}")}, MaxTokens: 100})
			}
			if scenario == "quorum" {
				q.Policy = "QUORUM"
				q.Quorum = 2
			}
			if scenario == "timeout" {
				q.TimeoutAt = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
			}
			// A failed admission on the final child must not publish its four siblings.
			bad := q
			bad.Children = append([]contracts.SwarmChild(nil), q.Children...)
			bad.Children[4].Session.SpawnedFromEventID = rejectedOrigin
			if err = repo.StartSwarm(ctx, *parent, bad); err == nil {
				t.Fatal("admitted child with forged origin")
			}
			if _, err = repo.GetRun(ctx, o, q.Children[0].Run.ID); !errors.Is(err, contracts.ErrNotFound) {
				t.Fatal("partial swarm", err)
			}
			if err = repo.RecordSwarmBudget(ctx, *parent, q.GroupID, json.RawMessage(`{"budget":500}`)); err != nil {
				t.Fatal(err)
			}
			const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
			if scenario == "all" {
				state := parent.TaintState.Clone()
				state.Taint(1, "web_fetch")
				if err := repo.SaveTaint(ctx, *parent, state); err != nil {
					t.Fatal(err)
				}
			}
			fanout := telemetry.Restore(ctx, traceParent, "lamp=swarm")
			if err = repo.StartSwarm(contracts.WithDispatchLimits(fanout, 5, 8), *parent, q); err != nil {
				t.Fatal(err)
			}
			parked, err := repo.GetRun(ctx, o, pr.ID)
			if err != nil || parked.Status != contracts.RunWaitingSubagents || parked.LeaseOwner != "" {
				t.Fatalf("parent status %v %v", parked.Status, err)
			}
			if err = repo.StartSwarm(ctx, *parent, q); !errors.Is(err, contracts.ErrStaleLeaseFence) {
				t.Fatalf("expired parent re-spawned: %v", err)
			}
			var wantLinks []contracts.TraceLink
			if scenario == "timeout" {
				n, err := repo.ExpireSwarms(ctx, 4)
				if err != nil || n != 0 {
					t.Fatalf("before deadline: %d wakeups, %v", n, err)
				}
				if r, err := repo.GetRun(ctx, o, pr.ID); err != nil || r.Status != contracts.RunWaitingSubagents {
					t.Fatalf("parent before deadline: %s, %v", r.Status, err)
				}
				fixture.SetDeadline(q.GroupID, time.Unix(0, 0).UTC())
				n, err = repo.ExpireSwarms(ctx, 4)
				if err != nil || n != 1 {
					t.Fatalf("timeout %d %v", n, err)
				}
				n, err = repo.ExpireSwarms(ctx, 4)
				if err != nil || n != 0 {
					t.Fatal("second timeout", n, err)
				}
			} else {
				var claims []*contracts.Run
				boundaries := map[string]bool{parent.TaintState.BoundaryNonce: true}
				for i := 0; i < 5; i++ {
					c, err := repo.ClaimRun(ctx, fmt.Sprint("child-", i), time.Minute)
					if err != nil || c == nil || c.ID == pr.ID {
						t.Fatalf("sibling %d: %v %v", i, c, err)
					}
					if c.TraceParent != traceParent || c.TraceState != "lamp=swarm" {
						t.Fatalf("sibling %d lost fan-out context", i)
					}
					state := c.TaintState
					if boundaries[state.BoundaryNonce] || state.Validate() != nil || state.IsTainted != (scenario == "all") ||
						(state.IsTainted && !slices.Contains(state.TaintSources, "web_fetch")) {
						t.Fatalf("sibling %d reused a boundary or lost parent provenance", i)
					}
					boundaries[state.BoundaryNonce] = true
					link := contracts.TraceLink{TraceParent: fmt.Sprintf("00-4bf92f3577b34da6a3ce929d0e0e4736-%016x-01", i+1), TraceState: c.TraceState}
					if err = repo.RecordRunSpan(telemetry.Restore(ctx, link.TraceParent, link.TraceState), *c); err != nil {
						t.Fatal(err)
					}
					wantLinks = append(wantLinks, link)
					claims = append(claims, c)
				}
				if scenario == "cancel" {
					if _, err = repo.CancelRun(ctx, o, pr.ID); err != nil {
						t.Fatal(err)
					}
				}
				complete := func(claims []*contracts.Run) {
					t.Helper()
					var wg sync.WaitGroup
					for _, c := range claims {
						wg.Add(1)
						go func() {
							defer wg.Done()
							if _, e := repo.CommitRunStep(ctx, *c, contracts.RunStep{Status: contracts.RunCompleted, SwarmSummary: "evidence " + c.ID, SwarmDetailURI: reportURI, SwarmDetailBytes: 4097}); e != nil {
								t.Error(e)
							}
						}()
					}
					wg.Wait()
				}
				n := 5
				if scenario == "quorum" {
					// One failed member does not contribute a successful vote.
					if _, err = repo.CommitRunStep(ctx, *claims[0], contracts.RunStep{Status: contracts.RunFailed, LastError: "worker failed"}); err != nil {
						t.Fatal(err)
					}
					claims = claims[1:]
					complete(claims[:1])
					claims = claims[1:]
					if r, e := repo.GetRun(ctx, o, pr.ID); e != nil || r.Status != contracts.RunWaitingSubagents {
						t.Fatalf("failed child counted for quorum: %s %v", r.Status, e)
					}
					n = 1
				}
				complete(claims[:n])
				if scenario == "quorum" {
					r, e := repo.GetRun(ctx, o, pr.ID)
					if e != nil || r.Status != contracts.RunQueued {
						t.Fatalf("quorum: %s %v", r.Status, e)
					}
					complete(claims[n:])
				}
			}
			if scenario != "timeout" {
				if scenario == "cancel" && fixture.ShiftEnqueue != nil {
					fixture.ShiftEnqueue(q.GroupID)
				}
				work, e := repo.PendingSwarmBudgets(ctx, 64)
				if e != nil || len(work) != 5 {
					t.Fatalf("terminal settlement jobs: %d %v", len(work), e)
				}
				for _, job := range work {
					if job.ChildRunID == "" || job.GroupID != q.GroupID {
						t.Fatal("expected child settlement", job)
					}
					if e = repo.AckSwarmBudget(ctx, job.GroupID, job.ChildRunID); e != nil {
						t.Fatal(e)
					}
				}
				work, e = repo.PendingSwarmBudgets(ctx, 64)
				if e != nil || len(work) != 0 {
					t.Fatalf("duplicate settlement work %v %v", work, e)
				}
			}
			got, err := repo.GetRun(ctx, o, pr.ID)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "cancel" {
				if got.Status != contracts.RunCanceled {
					t.Fatal("canceled parent reactivated")
				}
				return
			}
			var cp struct {
				Result swarmResult `json:"swarm_result"`
			}
			if err = json.Unmarshal(got.Checkpoint, &cp); err != nil || len(cp.Result.Members) != 5 || got.Status != contracts.RunQueued {
				t.Fatal("missing join", got.Status, string(got.Checkpoint), err)
			}
			for i, m := range cp.Result.Members {
				if m.TaskKey != fmt.Sprint(i) {
					t.Fatal("member order", m)
				}
				if scenario == "all" && (m.Summary != "evidence "+m.RunID || m.DetailURI != reportURI) {
					t.Fatal("unusable report", m)
				}
			}
			if (scenario == "timeout") != (cp.Result.Status == "TIMED_OUT") {
				t.Fatal(cp.Result.Status)
			}
			events, err := repo.ListRunEvents(ctx, o, room.ID, 0, 128)
			if err != nil {
				t.Fatal(err)
			}
			joins := 0
			for _, e := range events {
				if e.Type == "swarm.updated" {
					var g swarmResult
					if err = json.Unmarshal(e.Data, &g); err != nil {
						t.Fatal(err)
					}
					if g.Status == "COMPLETED" || g.Status == "TIMED_OUT" {
						joins++
					}
				}
			}
			if joins != 1 {
				t.Fatalf("%d join events", joins)
			}
			resumed, err := repo.ClaimRun(ctx, "synthesis-worker", time.Minute)
			if err != nil || resumed == nil || resumed.ID != parent.ID {
				t.Fatal("barrier resume", err)
			}
			links, err := repo.SwarmTrace(ctx, *resumed, q.GroupID)
			if err != nil || !slices.Equal(links.Links, wantLinks) {
				t.Fatal("barrier lost child invocation links", links, err)
			}
			if scenario == "timeout" && links.StragglerAgentID != "" ||
				scenario != "timeout" && links.StragglerAgentID != "computer-operator" ||
				links.SlowestStragglerMS < links.FastestMemberMS || links.BarrierWaitMS < links.SlowestStragglerMS {
				t.Fatalf("inconsistent committed barrier timing: %+v", links.SwarmTiming)
			}
			tree, err := repo.TraceTree(ctx, o, parent.ID)
			if err != nil || len(tree.Nodes) != 6 || tree.Nodes[0].SubtreeUsage.ChildRuns != 5 || tree.Nodes[0].StragglerAgentID != links.StragglerAgentID ||
				tree.Nodes[0].BarrierWaitMS != links.BarrierWaitMS || tree.Nodes[0].SlowestStragglerMS != links.SlowestStragglerMS {
				t.Fatalf("trace tree missing committed barrier: %+v %v", tree, err)
			}
			for _, n := range tree.Nodes[1:] {
				if n.ParentRunID != parent.ID || n.DelegationKind != "spawn_swarm" || n.AllocatedTokenBudget != 100 || n.AgentID != "computer-operator" {
					t.Fatalf("invalid delegation metadata %+v", n)
				}
				if n.Status == string(contracts.RunCompleted) && (n.OffloadedArtifactBytes != 4097 || n.ReturnedSummaryChars != int64(len("evidence "+n.RunID))) {
					t.Fatalf("lost summary accounting %+v", n)
				}
			}
			if _, err := repo.SwarmTrace(ctx, *parent, q.GroupID); err == nil {
				t.Fatal("expired lease authorized a barrier read")
			}
			// This isolates the observation clock from lease and timeout clocks.
			// Force the recorded join to predate admission. Even then, the committed
			// completion order and the set of members observed at quorum are immutable.
			wantCount := map[string]int{"all": 5, "quorum": 3, "timeout": 0}[scenario]
			orders := fixture.RegressJoin(q.GroupID, wantCount)
			if len(orders) != wantCount {
				t.Fatalf("completion order %v, want %d positions", orders, wantCount)
			}
			for i := 1; i <= wantCount; i++ {
				if !orders[i] {
					t.Fatalf("missing barrier order %d", i)
				}
			}
			again, err := repo.SwarmTrace(ctx, *resumed, q.GroupID)
			if err != nil || again.SwarmTiming != (contracts.SwarmTiming{StragglerAgentID: links.StragglerAgentID}) {
				t.Fatalf("clock regression changed the committed join: %+v %v", again.SwarmTiming, err)
			}
			frozen, err := repo.TraceTree(ctx, o, parent.ID)
			if err != nil || len(frozen.Nodes) != 6 || frozen.Nodes[0].StragglerAgentID != links.StragglerAgentID ||
				frozen.Nodes[0].BarrierWaitMS != 0 || frozen.Nodes[0].SlowestStragglerMS != 0 || frozen.Nodes[0].FastestMemberMS != 0 {
				t.Fatalf("clock regression changed tree timing: %+v %v", frozen, err)
			}
		})
	}
}
