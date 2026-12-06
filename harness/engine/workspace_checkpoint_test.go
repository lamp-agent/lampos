package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type checkpointJob struct {
	jobToolFixture
	file       string
	operations map[string]bool
}

func TestWorkspaceCheckpointFiltersExecutionLane(t *testing.T) {
	p := DefaultPrimaryProfile()
	p.ComputerAccess = true
	p.ToolNames = []string{"computer_exec", "computer_install", "computer_terminal", "computer_browser_click", "computer_desktop_action", "computer_desktop_snapshot", "edge_read_file", "run_skill_script", "expose_port", "run_tool_script", "save_memory"}
	for _, policy := range []string{api.AgentSandboxPersonal, api.AgentSandboxHybridEdge, api.AgentSandboxClientEdge, api.AgentSandboxEphemeral} {
		p.SandboxPolicy = policy
		step := runStep{profile: p}
		for _, tool := range p.ToolNames {
			want := policy == api.AgentSandboxPersonal && (tool == "computer_exec" || tool == "computer_install" || tool == "computer_desktop_action")
			if step.mutatesWorkspace(call("test", tool, "{}")) != want {
				t.Fatalf("policy %s tool %s", policy, tool)
			}
		}
	}
}

func (j *checkpointJob) StartToolJob(_ context.Context, _ api.Scope, _ string, key string, _ providers.ToolCall) (hands.JobReceipt, error) {
	if !j.operations[key] {
		j.operations[key] = true
		j.file += "appended\n"
	}
	return hands.JobReceipt{ID: key, Status: hands.JobSucceeded, Result: &hands.Result{Stdout: "OK"}}, nil
}

func TestDurableWorkspaceCheckpointSurvivesLostToolCommit(t *testing.T) {
	for _, viaCode := range []bool{false, true} {
		name := "direct"
		if viaCode {
			name = "code"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			jobs := &checkpointJob{operations: map[string]bool{}}
			cache := map[string]hands.SnapshotResult{}
			blobs := map[string]string{}
			p := DefaultPrimaryProfile()
			p.ToolNames = []string{"computer_exec", "run_tool_script"}
			p.ComputerAccess = true
			p.CodeModeEnabled = true
			vm, err := codemode.New(codemode.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			modelCalls := 0
			busy := map[bool]bool{true: true, false: true}
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				modelCalls++
				if req.Messages[len(req.Messages)-1].Role == api.Tool {
					return finish(emit)
				}
				if viaCode {
					return batch(emit, codeCall("script", `tools.computer_exec({});return tools.computer_exec({});`))
				}
				return batch(emit, call("direct", "computer_exec", "{}"))
			}}
			h, s := setup(t, Config{Primary: p, Tools: jobs, RemoteTools: jobs, CodeMode: vm, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
				CaptureWorkspace: func(ctx context.Context, o api.Scope, r hands.SnapshotRequest) (hands.SnapshotResult, error) {
					s, err := harness.ToolSession(ctx, o)
					if err != nil || s.ID != r.SessionID || r.Validate() != nil {
						t.Fatal("unbound capture", err, r)
					}
					before := r.PreviousDigest == ""
					if busy[before] {
						busy[before] = false
						return hands.SnapshotResult{}, hands.StatusError{Code: 409}
					}
					if prev, ok := cache[r.OperationID]; ok {
						return prev, nil
					}
					sum := sha256.Sum256([]byte(jobs.file))
					digest := hex.EncodeToString(sum[:])
					out := hands.SnapshotResult{Digest: digest}
					if r.PreviousDigest != "" {
						if _, ok := blobs[r.PreviousDigest]; !ok {
							t.Fatal("missing preimage")
						}
						out.AddedPaths = []string{"notes.txt"}
						out.LinesAdded = len(jobs.operations)
					}
					blobs[digest] = jobs.file
					cache[r.OperationID] = out
					return out, nil
				}})
			db := h.cfg.Store.(*store.Memory)
			queue := &controlledRuns{RunStore: db, dropToolCommit: true}
			h.cfg.Durable = readyJobRuns{RunStore: queue}
			if _, err = db.CreateRun(ctx, store.Run{Owner: s.Owner, SessionID: s.ID, Input: []byte(`{"Text":"edit"}`)}); err != nil {
				t.Fatal(err)
			}
			r := claimStepTest(t, db, "original")
			waits := 0
			for i := 0; i < 20 && err == nil; i++ {
				r, err = h.ExecuteRunStep(ctx, r)
				if err == nil && r.Status == store.RunWaitingTimer {
					if waits == 0 && len(jobs.operations) != 0 {
						t.Fatal("busy source allowed a file write")
					}
					waits++
					r = claimStepTest(t, db, "workspace-retry")
				}
			}
			if !errors.Is(err, errCheckpointIO) || waits != 2 {
				t.Fatal("injected commit loss", err)
			}
			before, err := db.Checkpoints(ctx, s.Owner, s.ID, 0, 10)
			if err != nil || len(before) != 1 || before[0].FilesChangedCount != 0 || blobs[before[0].ManifestDigest] != "" {
				t.Fatal(before, err)
			}
			if err = db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			r = claimStepTest(t, db, "replacement")
			r, err = untilCodeStops(t, h, r)
			if err != nil || r.Status != store.RunCompleted {
				t.Fatal(r.Status, err)
			}
			all, err := db.Checkpoints(ctx, s.Owner, s.ID, 0, 10)
			if err != nil || len(all) != 2 {
				t.Fatal(all, err)
			}
			post := all[0]
			wantWrites := 1
			if viaCode {
				wantWrites = 2
			}
			if post.SeqNo != before[0].SeqNo+1 || post.StepNo != 1 || post.RunID != r.ID || post.FilesChangedCount != 1 || post.LinesAdded != wantWrites || len(cache) != 2 || len(jobs.operations) != wantWrites || modelCalls != 2 {
				t.Fatal(all, jobs.operations, modelCalls)
			}
			got, err := db.ResolveCheckpoint(ctx, s.Owner, s.ID, post.SeqNo, post.ID)
			if err != nil || blobs[got.ManifestDigest] != jobs.file {
				t.Fatal("rewind checkpoint missing", got, err)
			}
			foreign := api.Scope{TenantID: "other", UserID: s.Owner.UserID}
			if _, err = db.ResolveCheckpoint(ctx, foreign, s.ID, post.SeqNo, post.ID); !errors.Is(err, store.ErrNotFound) {
				t.Fatal("cross-tenant checkpoint", err)
			}
		})
	}
}
