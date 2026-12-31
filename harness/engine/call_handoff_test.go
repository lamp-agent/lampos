package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallHandoffEdgeRead(t *testing.T) {
	for _, mode := range []string{"read", "different file", "second call", "rebound", "republished", "rewound"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			owner := api.Scope{TenantID: "personal", UserID: "reader"}
			_, primary, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			agents := db.AgentRegistry()
			const agent = "call-reader"
			blueprint := registry.Version{SystemPrompt: "Review one document.", SandboxPolicy: registry.ClientEdge,
				ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"edge_read_file", "edge_list_files", "edge_write_file"}}}
			if _, err = agents.Create(ctx, owner, registry.Definition{ID: agent, Archetype: registry.Companion}, blueprint); err != nil {
				t.Fatal(err)
			}
			if _, err = agents.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			target, err := db.OpenAgentSession(ctx, owner, agent, "")
			if err != nil {
				t.Fatal(err)
			}
			mount := edge.Target{DeviceID: "laptop", MountID: "project"}
			reads := 0
			scripted := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				last := req.Messages[len(req.Messages)-1]
				for _, tool := range req.Tools {
					if tool.Name != "edge_read_file" && tool.Name != "ask_user" {
						t.Fatalf("extra capability %s", tool.Name)
					}
				}
				if last.Role == api.User {
					if last.UntrustedSource != "call_handoff" || last.TrustLevel != api.UntrustedExternal {
						t.Fatal("handoff was relabeled")
					}
					if mode == "different file" {
						return batch(emit, call("read", "edge_read_file", `{"path":"other.csv"}`))
					}
					return batch(emit, call("read", "edge_read_file", `{"path":"approved.csv"}`))
				}
				if mode == "read" || mode == "second call" {
					if last.UntrustedSource != "edge_read_file" || !strings.Contains(last.Parts[0].Text, "fixture contents") {
						t.Fatal("lost edge provenance")
					}
					if mode == "second call" {
						return batch(emit, call("again", "edge_read_file", `{"path":"approved.csv"}`))
					}
				}
				return finish(emit)
			}}
			h, err := New(Config{Store: db, Durable: &controlledRuns{RunStore: db}, Agents: agents,
				Chat:        func(context.Context, providers.Role) (providers.ChatProvider, error) { return scripted, nil },
				EdgeBinding: func(context.Context, api.Scope, string) (edge.Target, error) { return mount, nil },
				EdgeCapabilities: func(context.Context, api.Scope, edge.Target) (edge.Capabilities, error) {
					return edge.Capabilities{Read: true, Write: true}, nil
				},
				EdgeDispatch: func(_ context.Context, o api.Scope, r edge.Request) (edge.Response, error) {
					if o != owner || r.Operation != edge.Read || r.Path != "approved.csv" || r.DeviceID != "laptop" || r.MountID != "project" {
						t.Fatal("scope expanded")
					}
					reads++
					return edge.Response{Content: []byte("fixture contents")}, nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			event, err := h.commitCallFinal(ctx, &primary, CallRequest{Owner: owner, SessionID: primary.ID, SyncCallContext: true, CallID: uuid(), Mode: providers.Voice},
				api.User, "spoken", "Please review my document.", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			q := api.CallTask{SourceSessionID: primary.ID, SourceEventID: event.ID, SourceSeq: event.Seq, SessionID: target.ID,
				EdgeRead: &api.CallRead{DeviceID: mount.DeviceID, MountID: mount.MountID, Path: "approved.csv"}}
			const text = "Review approved.csv"
			review, err := contracts.ReviewCallTask(primary, target, []harness.SessionEvent{event}, q, text)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.CheckCallTask(ctx, target, review); err != nil {
				t.Fatal(err)
			}
			if _, err = h.SubmitRun(ctx, owner, target.ID, review.ActionHash, TurnInput{Text: text, CallHandoff: &review}); err != nil {
				t.Fatal(err)
			}
			run := claimStepTest(t, db, "first")
			for range 2 {
				run, err = h.ExecuteRunStep(ctx, run)
				if err != nil || run.Status != store.RunRunning {
					t.Fatalf("prepare: %s %q %v", run.Status, run.LastError, err)
				}
			}
			if err = db.ReleaseRunLease(ctx, run); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "rebound":
				mount.MountID = "changed"
			case "republished":
				_, err = agents.Publish(ctx, owner, agent, blueprint)
			case "rewound":
				_, err = db.RewindSession(ctx, owner, primary.ID, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			run, err = untilCodeStops(t, h, claimStepTest(t, db, "replacement"))
			want := 0
			if mode == "read" || mode == "second call" {
				want = 1
			}
			if reads != want || err != nil || mode == "read" && run.Status != store.RunCompleted ||
				mode == "second call" && (run.Status != store.RunFailed || run.LastError != "quota_exceeded") {
				t.Fatalf("reads=%d status=%s error=%q step error=%v", reads, run.Status, run.LastError, err)
			}
		})
	}
}
