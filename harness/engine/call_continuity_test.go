package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type callTimelineRepo interface {
	store.Repository
	store.WorkbenchHistoryStore
}

type continuityCompactor struct{ providers.Loopback }

func (continuityCompactor) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: "Earlier meetings are summarized."}}}, FinishReason: "stop"}, nil
}

func TestCallChatContinuity(t *testing.T) { exerciseCallChat(t, store.NewMemory()) }

func TestPostgresCallChatContinuity(t *testing.T) {
	db, _ := codePostgresPools(t)
	exerciseCallChat(t, store.NewPostgres(db))
}

// Exercise chat, realtime and chat again through the normal public drivers.
// The existing database fixture uses the same setup for both privacy modes.
func exerciseCallChat(t *testing.T, repo callTimelineRepo) {
	t.Helper()
	for _, tc := range []struct {
		name string
		sync bool
	}{{"shared", true}, {"private", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			owner := api.Scope{TenantID: "call-chat", UserID: uuid()}
			_, s, err := repo.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			foreign := api.Scope{TenantID: "other-call-chat", UserID: owner.UserID}
			dot, _, err := repo.EnsureDot(ctx, foreign)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range []harness.Memory{
				{ID: uuid(), DotID: s.DotID, Owner: owner, Scope: harness.UserGlobal, Fact: "The bicycle has a blue bell."},
				{ID: uuid(), DotID: dot.ID, Owner: foreign, Scope: harness.UserGlobal, Fact: "The bicycle has another tenant's secret."},
			} {
				if err := repo.Put(ctx, f); err != nil {
					t.Fatal(err)
				}
			}
			up := &testStream{events: make(chan providers.RealtimeEvent, 8)}
			realtime := &realtimeFixture{stream: up}
			var lastChat providers.ChatRequest
			chat := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				lastChat = req
				return finish(emit)
			}}
			var logs bytes.Buffer
			h, err := NewProfileFixture(Config{
				Store: repo, Memory: repo,
				Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
				Chat:     func(context.Context, providers.Role) (providers.ChatProvider, error) { return chat, nil },
				Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return realtime, nil },
				Compact: func(ctx context.Context, s harness.Session, _ HarnessProfile) error {
					return store.Compact(ctx, repo, s, store.DefaultPolicy(), continuityCompactor{})
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			const latest = "Discuss the bicycle destination"
			texts := []string{"raw evicted itinerary"}
			for i := range 9 {
				texts = append(texts, fmt.Sprintf("Meeting %d", i))
			}
			for _, msg := range append(texts, latest) {
				if err := h.RunTurn(ctx, owner, s.ID, TurnInput{Text: msg}, nil); err != nil {
					t.Fatal(err)
				}
			}
			before, err := repo.Recall(ctx, owner, s.ID)
			if err != nil || before.Summary == nil {
				t.Fatal("compacted chat", before, err)
			}
			instant, later := time.Duration(0), 91*time.Millisecond
			finals := []providers.RealtimeEvent{
				{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "u1", Text: "I spoke about the river"},
				{Kind: providers.TranscriptFinal, Role: api.Assistant, TurnID: "a1", Text: "We can cross the bridge", TTFA: &instant},
				{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "u2", Text: "I spoke about the forest"},
				{Kind: providers.TranscriptFinal, Role: api.Assistant, TurnID: "a2", Text: "We can follow the trail", TTFA: &later},
			}
			up.events <- providers.RealtimeEvent{Kind: providers.TranscriptDelta, Role: api.User, TurnID: "u1", Text: "private partial"}
			for _, e := range finals {
				up.events <- e
			}
			close(up.events)
			callID := uuid()
			err = (StreamDriver{h}).Run(ctx, CallRequest{Owner: owner, SessionID: s.ID, CallID: callID, Mode: providers.Video, SyncCallContext: tc.sync}, &testStream{})
			if err != nil {
				t.Fatal(err)
			}
			seed, _ := json.Marshal(realtime.options.Context)
			for _, want := range []string{before.Summary.Text, latest, "blue bell"} {
				if bytes.Contains(seed, []byte(want)) != tc.sync {
					t.Errorf("call setup should contain %q: %v, context %s", want, tc.sync, seed)
				}
			}
			if bytes.Contains(seed, []byte("raw evicted")) || bytes.Contains(seed, []byte("another tenant")) || !tc.sync && len(realtime.options.Context) > 0 {
				t.Errorf("incorrect call setup: %s", seed)
			}
			updated, err := repo.Recall(ctx, owner, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.sync && updated.Summary.CoveredThrough <= before.Summary.CoveredThrough || !tc.sync && updated.Head != before.Head {
				t.Errorf("call compaction before %+v after %+v", before, updated)
			}
			history, cursor, err := repo.WorkbenchHistory(ctx, owner, s.ID, before.Head, 80)
			if err != nil {
				t.Fatal(err)
			}
			var committed []harness.SessionEvent
			for _, e := range history {
				if e.Call != nil {
					committed = append(committed, e)
				}
			}
			wantCount := 0
			if tc.sync {
				wantCount = len(finals)
			}
			if len(committed) != wantCount || cursor != uint64(wantCount) {
				t.Fatalf("finals=%d cursor=%d, want %d", len(committed), cursor, wantCount)
			}
			for i, e := range committed {
				want := finals[i]
				if e.Text != want.Text || e.Role != want.Role || e.Modality != api.VideoCall || e.Call.CallID != callID || e.Call.TurnID != want.TurnID || !reflect.DeepEqual(e.Call.TTFAMs, want.TTFAMilliseconds()) {
					t.Errorf("persisted final %+v (%+v), want %+v", e, e.Call, want)
				}
			}
			if err := h.RunTurn(ctx, owner, s.ID, TurnInput{Text: "What did we decide?"}, nil); err != nil {
				t.Fatal(err)
			}
			follow, _ := json.Marshal(lastChat.Messages)
			for _, e := range finals {
				if bytes.Contains(follow, []byte(e.Text)) != tc.sync {
					t.Errorf("after call: %q visible=%v, want %v", e.Text, bytes.Contains(follow, []byte(e.Text)), tc.sync)
				}
				if bytes.Contains(logs.Bytes(), []byte(e.Text)) {
					t.Error("transcript in audit log")
				}
			}
			if bytes.Contains(follow, []byte("private partial")) {
				t.Error("partial ASR persisted in chat")
			}
			if logsContains := logs.String(); strings.Count(logsContains, "realtime call opened") != 1 || strings.Count(logsContains, "realtime call ended") != 1 || strings.Contains(logsContains, callID) || strings.Contains(logsContains, "private partial") {
				t.Errorf("call audit: %s", logsContains)
			}
		})
	}
}

func TestCallMemoryTermsFindChineseTopic(t *testing.T) {
	terms := callMemoryTerms([]string{"周末我想去骑自行车。"})
	if !slices.Contains(terms, "自行车") {
		t.Fatal(terms)
	}
}

func TestCallMemoryTermsKeepMiddleEntities(t *testing.T) {
	var passage strings.Builder
	for r := '一'; r < '一'+400; r++ {
		passage.WriteRune(r)
	}
	for _, prefix := range []string{"", strings.Repeat("earlier ", 256), passage.String()} {
		terms := callMemoryTerms([]string{prefix + "上周二和老王讨论的PG分片方案，" + prefix})
		for _, want := range []string{"上周二", "老王", "讨论", "PG", "PG分片", "分片方案", "分片", "方案"} {
			if !slices.Contains(terms, want) {
				t.Errorf("missing %q in %q", want, terms)
			}
		}
	}
	terms := callMemoryTerms([]string{"one two three four five six seven eight nine ten one eleven twelve thirteen fourteen fifteen sixteen seventeen"})
	if len(terms) != 16 || !slices.Contains(terms, "sixteen") {
		t.Fatal(terms)
	}
}

func TestCallMemoryHybridSearchGetsOriginalUtterance(t *testing.T) {
	probe := &checkpointMemoryProbe{}
	h, s := setup(t, Config{TemporalMemory: probe, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	h.cfg.Memory = h.cfg.Store.(harness.AgentMemoryStore)
	p, err := h.ResolveExecutionSpec(t.Context(), s, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	const text = "Do you remember 上周二和老王讨论的PG分片方案, including the alternatives?"
	if _, err := h.relevantMemory(t.Context(), s, p, []string{text}); err != nil {
		t.Fatal(err)
	}
	if probe.searches != 1 || probe.query != text {
		t.Fatalf("search count %d, query %q", probe.searches, probe.query)
	}
}

func TestCallFinalChecksRegisteredMediaSpeaker(t *testing.T) {
	ctx := context.Background()
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	repo := artifacts.NewMemoryWithSessions(h.cfg.Store)
	h.cfg.Artifacts = repo
	req := CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), SyncCallContext: true, Mode: providers.Video}
	scope := artifacts.CallScope{Owner: s.Owner, SessionID: s.ID, CallID: req.CallID, TurnID: "turn-a", Role: api.User}
	ref, err := repo.PutCall(ctx, scope, "image/jpeg", []byte("test frame"))
	if err != nil {
		t.Fatal(err)
	}
	media := []api.Attachment{{URI: ref.URI, MIME: ref.MIME}}
	if _, err := h.commitCallFinal(ctx, &s, req, api.Assistant, scope.TurnID, "foreign speaker", media, nil); err == nil {
		t.Fatal("accepted attachment registered to another speaker")
	}
	if _, err := h.commitCallFinal(ctx, &s, req, api.User, scope.TurnID, "a frame", media, nil); err != nil {
		t.Fatal(err)
	}
}
