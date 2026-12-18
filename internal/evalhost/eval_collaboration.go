package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	canvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/hands"
	timeline "github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	coordinator "github.com/lamp-agent/lampos/harness/rewind"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/providers"
)

// Withhold background claims. Every admission, checkpoint and lease transition
// still belongs to the real durable store and each worker advances a fenced run.
type evalWorkQueue struct{ store.RunStore }

func (evalWorkQueue) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

type evalModelScript struct {
	providers.Loopback
	stream func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error
}

func (m evalModelScript) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return m.stream(ctx, r, emit)
}
func evalCall(emit func(providers.ChatDelta) error, id, name string, args any) error {
	raw, err := json.Marshal(args)
	if err != nil {
		return err
	}
	return emit(providers.ChatDelta{FinishReason: "tool_calls", ToolCalls: []providers.ToolCall{{ID: id, Name: name, Arguments: string(raw)}}})
}
func evalSay(emit func(providers.ChatDelta) error, s string) error {
	return emit(providers.ChatDelta{Text: s, FinishReason: "stop"})
}

func (e *nativeEpisode) runCollaboration(ctx context.Context, in nativeInput) (err error) {
	// Standalone SQL evaluations also need an isolated queue. A claim against
	// a shared operational pool could otherwise take another trial's run.
	if e.Options.Storage == "postgres-valkey" && e.Options.SelectedAgent() == nil {
		first, _, closeStore, err := nativeCrashStores(ctx, e.Options.Storage, e.Options.CrashPostgresDSN)
		if err != nil {
			return err
		}
		defer func() {
			if e.Harness != nil {
				e.Harness.Close()
				e.Harness = nil
			}
			_ = closeStore()
		}()
		_, s, err := first.EnsureDot(ctx, e.Owner)
		if err != nil {
			return err
		}
		e.Repository, e.Store, e.Session = first, first, s
	}
	if e.Request.OpenView != nil {
		defer func() {
			if e.finishLiveView != nil {
				err = errors.Join(err, e.finishLiveView())
			}
		}()
	} else if e.Request.ResponseDirectives != "" {
		defer func() {
			if err != nil || e.DurableRunID == "" {
				return
			}
			var cursor uint64
			for {
				frames, readErr := e.Repository.(store.RunStore).ListRunEvents(ctx, e.Owner, e.Session.ID, cursor, 200)
				if readErr != nil {
					err = readErr
					return
				}
				for _, frame := range frames {
					if frame.RunID == e.DurableRunID {
						kind, data := gateway.EvalFrame(frame)
						e.PresentationFrames = append(e.PresentationFrames, eval.PresentationFrame{Type: kind, Data: data})
					}
				}
				if len(frames) < 200 {
					return
				}
				cursor = frames[len(frames)-1].Seq
			}
		}()
	}
	switch in.Scenario {
	case "plan_tail":
		return e.planEpisode(ctx, in)
	case "swarm_join":
		return e.swarmEpisode(ctx, in)
	case "rewind_both":
		return e.rewindEpisode(ctx, in)
	case "canvas_rebase":
		return e.canvasEpisode(ctx, in)
	}
	return api.ErrInvalid
}
func (e *nativeEpisode) claimWork(ctx context.Context, worker string) (store.Run, error) {
	r, err := e.Repository.(store.RunStore).ClaimRun(ctx, worker, 5*time.Minute)
	if err != nil {
		return store.Run{}, err
	}
	if r == nil || r.Owner != e.Owner {
		return store.Run{}, errors.New("expected an isolated evaluation lease")
	}
	return *r, nil
}
func (e *nativeEpisode) work(ctx context.Context, r store.Run) (store.Run, error) {
	for range 48 {
		if r.Status != store.RunRunning {
			return r, nil
		}
		next, err := e.Harness.ExecuteRunStep(ctx, r)
		if err != nil {
			return r, err
		}
		r = next
	}
	return r, errors.New("evaluation durable step limit")
}
func (e *nativeEpisode) submitWork(ctx context.Context, text string) (store.Run, error) {
	r, err := e.Harness.SubmitRun(ctx, e.Owner, e.Session.ID, newUUID(), engine.TurnInput{Text: text, Overrides: e.Overrides})
	if err != nil {
		return store.Run{}, err
	}
	e.DurableRunID = r.ID
	if e.Request.OpenView != nil {
		e.finishLiveView = e.OpenCommittedView(ctx, r)
	}
	claim, err := e.claimWork(ctx, "eval-coordinator")
	if err != nil {
		return claim, err
	}
	if claim.ID != r.ID {
		return claim, errors.New("wrong evaluation claim")
	}
	return e.work(ctx, claim)
}
func (e *nativeEpisode) planEpisode(ctx context.Context, in nativeInput) error {
	var tails []int
	e.OnRequest = func(r providers.ChatRequest) {
		last := r.Messages[len(r.Messages)-1]
		if len(last.Parts) > 0 {
			var rev int
			if _, err := fmt.Sscanf(last.Parts[0].Text, "<active_plan revision=\"%d\"", &rev); err == nil {
				tails = append(tails, rev)
			}
		}
	}
	script := evalModelScript{stream: func(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := r.Messages[len(r.Messages)-1]
		tail := last.Parts[0].Text
		if !strings.Contains(tail, "<active_plan ") {
			return evalCall(emit, "write", "plan_write", map[string]any{"expected_revision": 0, "goal": "Review the release", "items": []map[string]string{{"item_id": "review", "title": "Review the changes"}}})
		}
		if strings.Contains(tail, `revision="1"`) {
			return evalCall(emit, "update", "plan_update", map[string]any{"expected_revision": 1, "changes": []map[string]string{{"item_id": "review", "status": "completed"}}})
		}
		return evalSay(emit, "Release review completed.")
	}}
	if err := e.Open(ctx, script, func(c *engine.Config) {
		c.Durable = evalWorkQueue{e.Repository.(store.RunStore)}
		c.Primary.ToolNames = []string{"plan_write", "plan_update"}
	}); err != nil {
		return err
	}
	r, err := e.submitWork(ctx, in.Prompt)
	if err != nil {
		return err
	}
	evs, err := e.Repository.(store.RunStore).ListRunEvents(ctx, e.Owner, e.Session.ID, 0, 128)
	if err != nil {
		return err
	}
	var revisions []int
	var final plan.Ledger
	for _, ev := range evs {
		if ev.Type == "agent.plan.updated" {
			if err := json.Unmarshal(ev.Data, &final); err != nil {
				return err
			}
			revisions = append(revisions, final.Revision)
		}
	}
	completed := len(final.Items) > 0
	for _, item := range final.Items {
		completed = completed && item.Status == "completed"
	}
	e.Observe("platform.plan", map[string]any{"tail_revisions": tails, "committed_revisions": revisions, "all_completed": completed, "status": r.Status})
	return nil
}
func (e *nativeEpisode) canvasEpisode(ctx context.Context, in nativeInput) error {
	db := e.Repository.(canvas.Store)
	a := canvas.Actor{Type: canvas.User, ID: e.Owner.UserID, AgentID: e.Session.AgentID, AgentVersion: e.Session.AgentVersion}
	id := newUUID()
	doc, err := db.WriteCanvas(ctx, e.Owner, e.Session.ID, a, canvas.Edit{CanvasID: id, OperationID: newUUID(), Action: "create", Kind: "markdown", Title: "Release notes", Content: "draft intro\nmiddle\ndraft ending"})
	if err != nil {
		return err
	}
	ctx = replay.BindResource(ctx, doc.ID, "release-notes-canvas")
	_, err = db.WriteCanvas(ctx, e.Owner, e.Session.ID, a, canvas.Edit{CanvasID: id, OperationID: newUUID(), Action: "update", BaseRevision: doc.CurrentRevision, Content: "human intro\nmiddle\ndraft ending"})
	if err != nil {
		return err
	}
	script := evalModelScript{stream: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		for _, m := range r.Messages {
			if m.Role == api.Tool {
				return evalSay(emit, fmt.Sprintf("Updated <lamp-canvas id=\"%s\" revision=\"3\" />", id))
			}
		}
		return evalCall(emit, "patch", "canvas_patch", map[string]any{"canvas_id": id, "base_revision": 1, "operations": []map[string]string{{"type": "search_replace", "old_str": "draft ending", "new_str": "agent ending"}}})
	}}
	if err = e.Open(ctx, script, func(c *engine.Config) {
		c.Durable = evalWorkQueue{e.Repository.(store.RunStore)}
		c.Primary.ToolNames = []string{"canvas_patch", "canvas_read"}
	}); err != nil {
		return err
	}
	r, err := e.submitWork(ctx, in.Prompt+" Canvas "+id+" was at revision 1.")
	if err != nil {
		return err
	}
	got, err := db.ReadCanvas(ctx, e.Owner, e.Session.ID, id, 0)
	if err != nil {
		return err
	}
	e.PresentationCanvas = &got
	window, err := e.Store.Recall(ctx, e.Owner, e.Session.ID)
	if err != nil {
		return err
	}
	for _, ev := range window.Events {
		if ev.Role == api.Assistant && ev.Modality == api.Text {
			e.Answer = ev.Text
		}
	}
	e.Observe("platform.canvas", map[string]any{"content": got.Content, "revision": got.CurrentRevision, "status": r.Status})
	return nil
}
func (e *nativeEpisode) rewindEpisode(ctx context.Context, in nativeInput) error {
	appendText := func(s string, head uint64) (harness.SessionEvent, error) {
		return e.Repository.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: e.Owner, DotID: e.Session.DotID, SessionID: e.Session.ID, Role: api.User, Modality: api.Text, Text: s}, head)
	}
	first, err := appendText("verified", e.Session.LastSeq)
	if err != nil {
		return err
	}
	if _, err = appendText("abandoned", first.Seq); err != nil {
		return err
	}
	if e.rewind == nil {
		return errors.New("rewind evaluation requires a workspace fixture")
	}
	db := e.Repository.(timeline.TimelineStore)
	var op timeline.Operation
	evidence, err := e.rewind(ctx, func(digest string, snapshot func(context.Context, hands.SnapshotRequest) (hands.SnapshotResult, error)) error {
		cp := timeline.Checkpoint{ID: newUUID(), SessionID: e.Session.ID, SeqNo: first.Seq, Kind: "STEP", TargetKind: "CLOUD_COMPUTER", TargetID: e.Session.ID, ManifestDigest: digest}
		if err := db.SaveCheckpoint(ctx, e.Owner, cp); err != nil {
			return err
		}
		req := timeline.Request{OperationID: newUUID(), SessionID: e.Session.ID, Kind: timeline.Rewind, Mode: timeline.Both, TargetSeqNo: first.Seq, CheckpointID: cp.ID}
		svc := coordinator.Service{Store: db, NotFound: store.ErrNotFound, Head: func(ctx context.Context, o api.Scope, sid string) (coordinator.Head, error) {
			sess, err := e.Repository.Get(ctx, o, sid)
			return coordinator.Head{Active: sess.ActiveHead(), Last: sess.LastSeq, Revision: sess.LineageRevision}, err
		}, AuthorizeWorkspace: func(ctx context.Context, o api.Scope, sid string, ref timeline.Checkpoint) error {
			if o != e.Owner || sid != e.Session.ID || ref.ID != cp.ID || ref.ManifestDigest != digest {
				return api.ErrForbidden
			}
			return ctx.Err()
		}, Snapshot: func(ctx context.Context, o api.Scope, q hands.SnapshotRequest) (hands.SnapshotResult, error) {
			if o != e.Owner || q.SessionID != e.Session.ID {
				return hands.SnapshotResult{}, api.ErrForbidden
			}
			return snapshot(ctx, q)
		}}
		var err error
		op, err = svc.Execute(ctx, e.Owner, req)
		if err != nil {
			return err
		}
		// A client can retry the very same operation after losing its reply.
		again, err := svc.Execute(ctx, e.Owner, req)
		if err != nil {
			return err
		}
		if op.Stage != timeline.Completed || again.SafetyCheckpointID != op.SafetyCheckpointID || op.SafetyCheckpointID == "" {
			return errors.New("missing durable rewind completion or safety receipt")
		}
		return nil
	})
	if err != nil {
		return err
	}
	w, err := e.Repository.Recall(ctx, e.Owner, e.Session.ID)
	if err != nil {
		return err
	}
	var seen []string
	for _, x := range w.Events {
		if x.Role == api.User {
			seen = append(seen, x.Text)
		}
	}
	e.Observe("platform.rewind", map[string]any{"file_sha256": evidence.FileSHA256, "git_head": evidence.GitHead, "active_messages": seen, "distinct_safety": evidence.DistinctSafety})
	if err = e.Open(ctx, providers.Loopback{}, nil); err != nil {
		return err
	}
	return e.Turn(ctx, in.Prompt)
}

type evalSwarmQueue struct {
	store.RunStore
	store.SwarmStore
	store.SwarmBudgetStore
}

func (evalSwarmQueue) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}
func (e *nativeEpisode) swarmEpisode(ctx context.Context, in nativeInput) error {
	var catalog registry.Store
	switch r := e.Repository.(type) {
	case *store.Memory:
		catalog = r.AgentRegistry()
	case *store.Postgres:
		catalog = r.AgentRegistry()
	default:
		return api.ErrInvalid
	}
	target := "computer-operator"
	builtins, err := skills.NewMemory(registry.BuiltinSkillPackages(), nil)
	if err != nil {
		return err
	}
	// A freshly migrated SQL namespace only contains Dot. Publish the
	// specialist dependency just as runtime startup does. Keep any revision
	// already supplied by the selected Agent's evaluation environment.
	if _, err = catalog.Get(ctx, e.Owner, target, 0); errors.Is(err, registry.ErrNotFound) {
		releases, err := registry.Builtins()
		if err != nil {
			return err
		}
		for _, release := range releases {
			if release.Definition.ID == target {
				if err := catalog.Seed(ctx, []registry.Seed{release}); err != nil {
					return err
				}
				break
			}
		}
	} else if err != nil {
		return err
	}
	if _, err := catalog.Install(ctx, e.Owner, target, registry.InstallOptions{}); err != nil {
		return err
	}
	if e.Options.SelectedAgent() == nil {
		id := "eval-coordinator"
		if _, err := catalog.Create(ctx, e.Owner, registry.Definition{ID: id, Archetype: registry.Companion, Visibility: registry.Private}, registry.Version{SystemPrompt: "Coordinate the review", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"spawn_swarm"}}, HandoffAgentIDs: []string{target}}); err != nil {
			return err
		}
		if _, err := catalog.Install(ctx, e.Owner, id, registry.InstallOptions{}); err != nil {
			return err
		}
		session, err := e.Repository.OpenAgentSession(ctx, e.Owner, id, "Parallel review")
		if err != nil {
			return err
		}
		e.Session = session
	}
	tasks := swarm.Request{Policy: "ALL", TimeoutSec: 60}
	for i := 0; i < 4; i++ {
		tasks.Tasks = append(tasks.Tasks, swarm.Task{Key: fmt.Sprintf("part%d", i), Agent: target, Prompt: fmt.Sprintf("Review section %d", i), MaxTokens: 10000})
	}
	var proposalError string
	activity := gateway.NewReviewerActivity(len(tasks.Tasks))
	script := evalModelScript{stream: func(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := r.Messages[len(r.Messages)-1]
		data := evalFixtureData(last, last.Parts[0].Text)
		if last.Role == api.Tool {
			var joined struct {
				Status string
				Error  string
			}
			if err := json.Unmarshal([]byte(data), &joined); err != nil || joined.Status != "COMPLETED" {
				proposalError = joined.Error
				return errors.New("reviewers did not join")
			}
			return evalSay(emit, "Combined the four reviews.")
		}
		if strings.HasPrefix(data, "Review section") {
			if err := activity.FixtureBarrier(ctx); err != nil {
				return err
			}
			if err := activity.FixtureService(ctx); err != nil {
				return err
			}
			return evalSay(emit, data+" completed")
		}
		return evalCall(emit, "fan-out", "spawn_swarm", tasks)
	}}
	if err := e.Open(ctx, script, func(c *engine.Config) {
		c.Agents = catalog
		c.Skills = builtins
		resolve := c.Chat
		c.Chat = func(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
			provider, err := resolve(ctx, role)
			if err != nil {
				return nil, err
			}
			return activity.Model(provider, e.Options.Replaying()), nil
		}
		c.Durable = evalSwarmQueue{e.Repository.(store.RunStore), e.Repository.(store.SwarmStore), e.Repository.(store.SwarmBudgetStore)}
		c.Primary.ToolNames = []string{"spawn_swarm"}
		c.Quota = quota.NewMemory()
		c.ChildGrant = func(_ context.Context, from, to harness.Session, _ engine.HarnessProfile) (json.RawMessage, error) {
			if from.ID != e.Session.ID || to.AgentID != target {
				return nil, api.ErrForbidden
			}
			return nil, nil
		}
	}); err != nil {
		return err
	}
	parent, err := e.submitWork(ctx, in.Prompt)
	if err != nil {
		return err
	}
	measure := map[string]any{"parked": parent.Status == store.RunWaitingSubagents, "lease_released": parent.LeaseOwner == "" && parent.LeaseExpiresAt.IsZero()}
	if parent.Status != store.RunWaitingSubagents {
		e.Observe("platform.swarm", measure)
		return fmt.Errorf("swarm coordinator did not park (status %s): %s, %s", parent.Status, parent.LastError, proposalError)
	}
	claims := make([]store.Run, 0, 4)
	groupEvents, err := e.Repository.(store.RunStore).ListRunEvents(ctx, e.Owner, parent.SessionID, 0, 200)
	if err != nil {
		return err
	}
	childKeys := map[string]string{}
	for _, frame := range groupEvents {
		if frame.RunID == parent.ID && frame.Type == "swarm.updated" {
			var group struct {
				Members []struct {
					ID  string `json:"child_run_id"`
					Key string `json:"task_key"`
				}
			}
			if err = json.Unmarshal(frame.Data, &group); err != nil {
				return err
			}
			for _, member := range group.Members {
				childKeys[member.ID] = member.Key
			}
		}
	}
	for i := range 4 {
		r, err := e.claimWork(ctx, fmt.Sprintf("reviewer-%d", i))
		if err != nil {
			return err
		}
		if childKeys[r.ID] == "" {
			return errors.New("claimed reviewer is absent from the coordinator's swarm receipt")
		}
		claims = append(claims, r)
	}
	// All four workers enter before any can finish. The ratio uses observed
	// overlapping worker durations, not a serial run with a different workload.
	var wg sync.WaitGroup
	var ready sync.WaitGroup
	ready.Add(len(claims))
	start := make(chan struct{})
	begin := time.Now()
	elapsed := make([]time.Duration, len(claims))
	errs := make([]error, len(claims))
	for i, child := range claims {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready.Done()
			<-start
			t := time.Now()
			trial := e.Request
			trial.CaseID += "/review/" + childKeys[child.ID]
			worker := replay.WithTrial(ctx, trial)
			done, err := e.work(gateway.WithReviewer(worker, child.ID), child)
			elapsed[i] = time.Since(t)
			if err == nil && done.Status != store.RunCompleted {
				err = fmt.Errorf("child status %s: %s", done.Status, done.LastError)
			}
			errs[i] = err
		}()
	}
	ready.Wait()
	begin = time.Now()
	close(start)
	wg.Wait()
	wall := time.Since(begin)
	if err := errors.Join(errs...); err != nil {
		return err
	}
	var total time.Duration
	for _, d := range elapsed {
		total += d
	}
	next, err := e.claimWork(ctx, "join")
	if err != nil {
		return err
	}
	var joined struct {
		Group struct {
			ID      string    `json:"swarm_group_id"`
			Timeout time.Time `json:"timeout_at"`
			Status  string
			Members []struct {
				Summary   string `json:"summary_text"`
				Key       string `json:"task_key"`
				RunID     string `json:"child_run_id"`
				SessionID string `json:"child_session_id"`
			}
		} `json:"swarm_result"`
	}
	if err = json.Unmarshal(next.Checkpoint, &joined); err != nil {
		return err
	}
	ctx = replay.BindResource(ctx, joined.Group.ID, "release-review-group")
	ctx = replay.BindTime(ctx, joined.Group.Timeout, "release-review-deadline")
	for _, member := range joined.Group.Members {
		ctx = replay.BindResource(ctx, member.RunID, "release-run-"+member.Key)
		ctx = replay.BindResource(ctx, member.SessionID, "release-session-"+member.Key)
	}
	done, err := e.work(ctx, next)
	if err != nil {
		return err
	}
	summaries := 0
	for _, m := range joined.Group.Members {
		if m.Summary != "" {
			summaries++
		}
	}
	measure["joined"], measure["members"], measure["worker_overlap"], measure["completed"] = next.ID == parent.ID && next.LeaseEpoch > parent.LeaseEpoch, summaries, float64(total)/float64(wall), done.Status == store.RunCompleted
	frames, err := e.Repository.(store.RunStore).ListRunEvents(ctx, e.Owner, parent.SessionID, 0, 200)
	if err != nil {
		return err
	}
	parked, joins := false, 0
	for _, frame := range frames {
		if frame.RunID != parent.ID || frame.Type != "run.status" {
			continue
		}
		var state struct{ Status store.RunStatus }
		if err = json.Unmarshal(frame.Data, &state); err != nil {
			return err
		}
		if state.Status == store.RunWaitingSubagents {
			parked = true
		} else if state.Status == store.RunQueued && parked {
			joins++
			parked = false
		}
	}
	measure["join_count"] = joins
	measure["peak_model_calls"], measure["distinct_reviewers"], measure["model_overlap"] = activity.Metrics()
	measure["fanout_wall_ms"] = float64(wall) / float64(time.Millisecond)
	if parallel := activity.ParallelService(); parallel > 0 {
		serialStart := time.Now()
		for range claims {
			if err := gateway.FixtureReviewWork(ctx); err != nil {
				return err
			}
		}
		serial := time.Since(serialStart)
		measure["serial_fixture_service_ms"] = float64(serial) / float64(time.Millisecond)
		measure["parallel_fixture_service_ms"] = float64(parallel) / float64(time.Millisecond)
		measure["fixture_service_speedup"] = float64(serial) / float64(parallel)
	}
	e.Observe("platform.swarm", measure)
	return nil
}
