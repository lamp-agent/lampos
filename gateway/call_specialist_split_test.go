package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type observedWorker struct {
	providers.Loopback
	request  chan providers.ChatRequest
	passport chan string
}

func TestSpeechPrewarmRejectsDraftAndWrongWorkload(t *testing.T) {
	f := newIdentityFixture(t)
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	for _, tc := range []struct {
		caller string
		speech bool
		draft  string
		status int
	}{
		{identity.Gateway, true, "", http.StatusUnauthorized},
		{identity.Realtime, false, "draft", http.StatusUnauthorized},
		{identity.Realtime, true, "draft", http.StatusBadRequest},
	} {
		raw, err := json.Marshal(prewarmRequest{Owner: f.root.Owner, SessionID: f.root.ID, Speech: tc.speech, Draft: tc.draft})
		if err != nil {
			t.Fatal(err)
		}
		token, err := f.keys[tc.caller].MintWorkload(identity.Runtime)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, brainPrefix+"Prewarm", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+token)
		reply := httptest.NewRecorder()
		mux.ServeHTTP(reply, req)
		if reply.Code != tc.status {
			t.Fatalf("caller=%s speech=%v expected %d got %d", tc.caller, tc.speech, tc.status, reply.Code)
		}
	}
}

func (w *observedWorker) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	token, _, err := identity.PassportFromContext(ctx)
	if err != nil {
		return err
	}
	select {
	case w.request <- r:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case w.passport <- token:
	case <-ctx.Done():
		return ctx.Err()
	}
	return emit(providers.ChatDelta{Text: "Inventory finished.", FinishReason: "stop"})
}

func TestSplitSpecialistCall(t *testing.T) {
	for _, mode := range []providers.CallMode{providers.Voice, providers.Video} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			f := newIdentityFixture(t)
			runtime := f.service
			windows := &prewarmRepository{Repository: f.repo}
			runtime.repo = windows
			runtime.budget = &speculative.SpeculationBudgetGuard{}
			runtime.config.Storage.Driver = "memory"
			runtime.admission = store.NewMemoryAdmission()
			runtime.agents = f.repo.AgentRegistry()
			runtime.artifacts = artifacts.NewMemoryWithSessions(f.repo)
			const target = "computer-operator"
			if _, err := runtime.agents.Install(ctx, f.root.Owner, target, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			spec, err := runtime.agents.Resolve(ctx, f.root.Owner, target, 0)
			if err != nil {
				t.Fatal(err)
			}
			revision := spec.Version.Version
			skillset, err := skills.NewMemory(registry.BuiltinSkillPackages(), nil)
			if err != nil {
				t.Fatal(err)
			}
			worker := &observedWorker{request: make(chan providers.ChatRequest, 1), passport: make(chan string, 1)}
			cfg := engine.Config{Store: f.repo, Durable: f.repo, Agents: runtime.agents, Skills: skillset, Admission: runtime.admission,
				Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return worker, nil }}
			runtime.configureRunIdentity(&cfg)
			runtime.kernel, err = engine.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.kernel.Close()
			defer runtime.stopPrewarm()
			mux := http.NewServeMux()
			runtime.mountBrain(mux)
			warmed := make(chan int, 1)
			brainServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != brainPrefix+"Prewarm" {
					mux.ServeHTTP(w, r)
					return
				}
				// Observe the actual signed request and pass it to the runtime
				// handler unchanged. The call never sends media in this RPC.
				raw, readErr := io.ReadAll(r.Body)
				var hint struct {
					Owner     api.Scope `json:"owner"`
					SessionID string    `json:"session_id"`
					Speech    bool      `json:"speech"`
				}
				if readErr != nil || !runtime.verifyBrainCaller(r, identity.Realtime) ||
					decodeCallJSON(bytes.NewReader(raw), &hint) != nil || hint.Owner != f.root.Owner ||
					hint.SessionID != f.root.ID || !hint.Speech {
					t.Error("invalid identity or unexpected speech prewarm payload")
				}
				r.Body = io.NopCloser(bytes.NewReader(raw))
				reply := httptest.NewRecorder()
				mux.ServeHTTP(reply, r)
				w.WriteHeader(reply.Code)
				_, _ = w.Write(reply.Body.Bytes())
				select {
				case warmed <- reply.Code:
				default:
					t.Error("unexpected duplicate speech prewarm")
				}
			}))
			defer brainServer.Close()
			client := func(role string) *brainClient {
				c, err := newBrainClient(brainServer.URL, "", f.keys[role])
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(c.client.CloseIdleConnections)
				return c
			}
			remote := client(identity.Realtime)
			local := store.NewMemory()
			projected := memoryCallStore{remoteWindowStore{local, remote}}
			model := newCallTaskWire()
			mediaArchive := memoryCallArtifacts{Store: artifacts.NewMemoryWithSessions(projected), brain: remote}
			phone, err := engine.New(engine.Config{Store: projected, Admission: projected, Agents: remoteAgentRegistry{remote}, MemoryForSession: remote.callMemoryForSession, Skills: skillset, Artifacts: mediaArchive, Chat: cfg.Chat,
				Primary: cfg.Primary, Worker: cfg.Worker, SpawnRemote: remote.spawn, CallTaskLookup: remote.callTaskStatus,
				Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return model, nil }})
			if err != nil {
				t.Fatal(err)
			}
			defer phone.Close()
			const userBearer = "split-call-user"
			access := &access{keys: []credentials{{f.root.Owner, sha256.Sum256([]byte(userBearer))}}, signingKey: []byte(strings.Repeat("s", 32))}
			media := &service{roles: Roles{Realtime: true}, kernel: phone, brain: remote, repo: local, access: access, artifacts: mediaArchive, config: Config{SyncCallContext: true}}
			mediaServer := httptest.NewServer(media.handler(func() bool { return true }))
			defer mediaServer.Close()
			edge := &service{roles: Roles{Gateway: true}, brain: client(identity.Gateway), access: access, config: Config{RealtimePublicURL: mediaServer.URL}}
			event := requestAPI(t, edge.handler(func() bool { return true }), "POST", "/v1/me/dot/calls", userBearer, `{"mode":"`+string(mode)+`"}`, "", 201)
			var grant callAccess
			if err := json.Unmarshal(event.Body.Bytes(), &grant); err != nil {
				t.Fatal(err)
			}
			conn, _, err := websocket.Dial(ctx, grant.SignalingURL, &websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			audio := []byte{1, 0, 3, 0}
			if err := wsjson.Write(ctx, conn, inboundCallFrame{Type: providers.AudioChunk, Data: audio, MIME: "audio/pcm"}); err != nil {
				t.Fatal(err)
			}
			waitCallEvent(t, ctx, model, providers.AudioChunk)
			before := windows.recalls.Load()
			model.in <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "spoken"}
			select {
			case status := <-warmed:
				if status != http.StatusOK {
					t.Fatalf("signed speech prewarm returned %d", status)
				}
			case <-ctx.Done():
				t.Fatal("speech start did not prewarm the separate runtime")
			}
			for windows.recalls.Load() == before {
				select {
				case <-ctx.Done():
					t.Fatal("runtime accepted the hint without hydrating the session window")
				case <-time.After(time.Millisecond):
				}
			}
			if events, err := f.repo.History(ctx, f.root.Owner, f.root.ID, 0, 10); err != nil || len(events) != 0 {
				t.Fatalf("speech prewarm changed history: %d events, %v", len(events), err)
			}
			model.in <- providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "spoken"}
			model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, TurnID: "spoken", Role: api.User, Text: "Check the workspace."}
			makeCall := func(id, agent string) *providers.ToolResult {
				model.in <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &providers.ToolCall{ID: id, Name: "spawn_subagent", Arguments: `{"target_agent_id":"` + agent + `","task":"inventory workspace"}`}}
				r := waitCallEvent(t, ctx, model, providers.ToolResultSubmit)
				if r.ToolResult == nil {
					t.Fatal("no tool result")
				}
				return r.ToolResult
			}
			if r := makeCall("invalid", "not-installed"); !r.IsError {
				t.Fatal("undeclared handoff succeeded")
			}
			res := makeCall("delegate", target)
			var receipt struct {
				ID      string `json:"session_id"`
				Agent   string `json:"agent_id"`
				Version int    `json:"agent_version"`
			}
			if res.IsError || json.Unmarshal(res.Output, &receipt) != nil || receipt.ID == "" || receipt.Agent != target || receipt.Version != revision {
				t.Fatalf("handoff result: %s", res.Output)
			}
			var raw string
			select {
			case raw = <-worker.passport:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			claims, err := f.keys[identity.Computerd].VerifyPassport(raw, f.root.Owner, receipt.ID, "computer:personal:exec")
			if err != nil || claims.AgentID != target || claims.AgentVersion != revision || claims.Act == nil || claims.Act.Act == nil || claims.Act.Act.AgentID != api.DefaultAgentID || claims.Act.ParentSessionID != f.root.ID {
				t.Fatalf("wrong delegated passport: %v", err)
			}
			request := <-worker.request
			if !slices.ContainsFunc(request.Messages, func(m providers.Message) bool {
				return m.Role == api.System && slices.ContainsFunc(m.Parts, func(p providers.Part) bool { return strings.Contains(p.Text, spec.Version.SystemPrompt) })
			}) {
				t.Fatal("worker did not receive the specialist prompt")
			}
			events, err := f.repo.History(ctx, f.root.Owner, f.root.ID, 0, 10)
			if err != nil || len(events) < 1 {
				t.Fatalf("missing authoritative event: %v", err)
			}
			final := events[0]
			wantModality := api.AudioCall
			if mode == providers.Video {
				wantModality = api.VideoCall
			}
			if final.Modality != wantModality || final.Role != api.User || final.Call == nil || final.Call.CallID != grant.CallID || final.Text != "Check the workspace." || len(final.Media) != 1 {
				t.Fatalf("unexpected call event: %+v", final)
			}
			child, err := f.repo.Get(ctx, f.root.Owner, receipt.ID)
			if err != nil || child.AgentID != target || child.AgentVersion != revision || child.SpawnedFromEventID != final.ID {
				t.Fatalf("bad child provenance: %+v %v", child, err)
			}
			scope := artifacts.CallScope{Owner: f.root.Owner, SessionID: f.root.ID, CallID: grant.CallID, TurnID: "spoken", Role: api.User}
			_, wav, err := edge.brain.readCallMedia(ctx, callMediaQuery{Scope: scope, URI: final.Media[0].URI})
			if err != nil || !bytes.Equal(wav, callWAV(audio)) {
				t.Fatal("edge could not read authoritative audio", err)
			}
			if _, err := local.Get(ctx, f.root.Owner, f.root.ID); !errors.Is(err, store.ErrNotFound) {
				t.Fatal("separate realtime repository acquired canonical data")
			}
			wrong := f.root.Owner
			wrong.TenantID = "different"
			if _, err := projected.Get(ctx, wrong, f.root.ID); !errors.Is(err, store.ErrNotFound) {
				t.Fatal("cross-tenant session read", err)
			}
		})
	}
}

func TestMemoryCallAdmissionScopesReplayAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newIdentityFixture(t)
	f.service.config.Storage.Driver = "memory"
	f.service.admission = store.NewMemoryAdmission()
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	client, err := newBrainClient(server.URL, "", f.keys[identity.Realtime])
	if err != nil {
		t.Fatal(err)
	}
	defer client.client.CloseIdleConnections()
	writer := memoryCallStore{remoteWindowStore{brain: client}}
	wrong, err := newBrainClient(server.URL, "", f.keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.client.CloseIdleConnections()
	refused := memoryCallStore{remoteWindowStore{brain: wrong}}
	if err := refused.WithSessionWrite(ctx, f.root.Owner, f.root.ID, func(context.Context) error { t.Fatal("computerd acquired a call writer"); return nil }); err == nil {
		t.Fatal("unsigned role check")
	}
	if _, err = writer.BeginMutation(ctx, f.root.Owner, f.root.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("mutation outside a call writer: %v", err)
	}
	err = writer.WithSessionWrite(ctx, f.root.Owner, f.root.ID, func(owned context.Context) error {
		generation := func(wantUsable bool) uint64 {
			t.Helper()
			gen, usable, err := f.repo.MutationGeneration(ctx, f.root.Owner, f.root.ID)
			if err != nil || usable != wantUsable {
				t.Fatalf("runtime mutation generation %d usable=%v err=%v", gen, usable, err)
			}
			return gen
		}
		before := generation(true)
		foreign := f.root.Owner
		foreign.UserID = "another"
		if _, err := writer.BeginMutation(owned, foreign, f.root.ID); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("foreign mutation: %v", err)
		}
		if _, err := writer.BeginMutation(owned, f.root.Owner, newUUID()); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("wrong session mutation: %v", err)
		}
		type begin struct {
			finish func(context.Context) error
			err    error
		}
		results := make(chan begin, 2)
		for range 2 {
			go func() {
				finish, err := writer.BeginMutation(owned, f.root.Owner, f.root.ID)
				results <- begin{finish, err}
			}()
		}
		first, second := <-results, <-results
		if first.err != nil || second.err != nil || generation(false) != before+2 {
			t.Fatalf("parallel mutations: %v %v", first.err, second.err)
		}
		if err := first.finish(ctx); err != nil || generation(false) != before+3 {
			t.Fatalf("first completion: %v", err)
		}
		if err := second.finish(ctx); err != nil || generation(true) != before+4 {
			t.Fatalf("second completion: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	final := harness.SessionEvent{ID: newUUID(), Owner: f.root.Owner, SessionID: f.root.ID, DotID: f.root.DotID, Seq: 1, Role: api.Assistant, Modality: api.VideoCall, Text: "Inventory complete.", Call: &harness.CallTurn{CallID: newUUID(), TurnID: "final"}}
	var acquiredByOtherWriter bool
	err = writer.WithSessionWrite(ctx, f.root.Owner, f.root.ID, func(owned context.Context) error {
		short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		err := f.service.admission.WithSessionWrite(short, f.root.Owner, f.root.ID, func(context.Context) error { acquiredByOtherWriter = true; return nil })
		stop()
		if !errors.Is(err, context.DeadlineExceeded) || acquiredByOtherWriter {
			t.Fatalf("admitted another writer into the call batch: %v", err)
		}
		foreign := final
		foreign.Owner.TenantID = "another"
		if _, err := writer.AppendEvent(owned, foreign, 0); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("foreign event: %v", err)
		}
		injected := final
		injected.Modality = api.Text
		injected.Call = nil
		if _, err := writer.AppendEvent(owned, injected, 0); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("non-call injection: %v", err)
		}
		_, err = writer.AppendEvent(owned, final, 0)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.WithSessionWrite(ctx, f.root.Owner, f.root.ID, func(owned context.Context) error {
		replay := final
		replay.Seq = 2
		saved, err := writer.AppendEvent(owned, replay, 1)
		if err != nil {
			return err
		}
		if saved.Seq != 1 {
			t.Fatal("replay created a second final")
		}
		replay.Text = "Different"
		if _, e := writer.AppendEvent(owned, replay, 1); !errors.Is(e, api.ErrConflict) {
			t.Fatal("changed replay accepted", e)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	holder, abort := context.WithCancel(ctx)
	inside := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- writer.WithSessionWrite(holder, f.root.Owner, f.root.ID, func(owned context.Context) error { close(inside); <-owned.Done(); return owned.Err() })
	}()
	select {
	case <-inside:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	abort()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := f.service.admission.WithSessionWrite(ctx, f.root.Owner, f.root.ID, func(context.Context) error { return nil }); err != nil {
		t.Fatal("runtime retained the writer after disconnect", err)
	}
}
