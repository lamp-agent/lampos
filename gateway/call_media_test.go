package gateway

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallMediaPlayedAudioAndSplitRead(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "one", UserID: "alex"}
	sessions := store.NewMemory()
	_, room, err := sessions.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemoryWithSessions(sessions)
	m := calls.NewMedia(o, room.ID, "c", providers.Voice, true, repo)
	pcm := bytes.Repeat([]byte{0, 23}, 24000)
	if err := m.Observe(providers.RealtimeEvent{Kind: providers.AudioChunk, TurnID: "a", Data: pcm}); err != nil {
		t.Fatal(err)
	}
	played := 300 * time.Millisecond
	refs, err := m.Attachments(ctx, "a", api.Assistant, &played)
	if err != nil || len(refs) != 1 {
		t.Fatal(refs, err)
	}
	token := strings.Repeat("x", 32)
	rt := &service{roles: Roles{Harness: true}, repo: sessions, agents: sessions.AgentRegistry(), artifacts: repo, internalToken: token}
	mux := http.NewServeMux()
	rt.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{brain: brain}
	get := func(owner api.Scope, callID string, extra ...string) *httptest.ResponseRecorder {
		values := url.Values{"uri": {refs[0].URI}, "session_id": {room.ID}, "turn_id": {"a"}, "role": {"assistant"}}
		for i := 0; i < len(extra); i += 2 {
			values.Set(extra[i], extra[i+1])
		}
		req := httptest.NewRequest("GET", "/v1/realtime/calls/"+callID+"/media?"+values.Encode(), nil)
		req.SetPathValue("call_id", callID)
		out := httptest.NewRecorder()
		edge.readCallMedia(out, req, owner)
		return out
	}
	out := get(o, "c")
	if out.Code != 200 || out.Header().Get("Content-Type") != "audio/wav" || len(out.Body.Bytes()) != 44+14400 || !bytes.Equal(out.Body.Bytes()[44:], pcm[:14400]) {
		t.Fatal(out.Code, out.Header(), out.Body.Len())
	}
	if leaked := get(api.Scope{TenantID: "two", UserID: o.UserID}, "c"); leaked.Code != 404 {
		t.Fatal("tenant guard", leaked.Code)
	}
	if leaked := get(o, "other"); leaked.Code != 404 {
		t.Fatal("call guard", leaked.Code)
	}
	if got := get(o, "c", "event_seq", "1"); got.Code != 404 {
		t.Fatal("uncommitted recording was downloadable", got.Code)
	}
	e, err := sessions.AppendEvent(ctx, harness.SessionEvent{
		Owner: o, ID: newUUID(), SessionID: room.ID, DotID: room.DotID, Role: api.Assistant,
		Modality: api.AudioCall, Text: "Heard prefix.", Media: refs,
		Call: &harness.CallTurn{CallID: "c", TurnID: "a"},
	}, room.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	seq := fmt.Sprint(e.Seq)
	saved := get(o, "c", "event_seq", seq)
	if saved.Code != 200 || !bytes.Equal(saved.Body.Bytes(), out.Body.Bytes()) ||
		saved.Header().Get("X-Lamp-Artifact-SHA256") == "" || !strings.HasSuffix(saved.Header().Get("Content-Disposition"), ".wav") {
		t.Fatal("saved turn", saved.Code, saved.Header())
	}
	for _, test := range [][]string{{"event_seq", fmt.Sprint(e.Seq + 1)}, {"turn_id", "next"}, {"role", "user"}} {
		if got := get(o, "c", "event_seq", seq, test[0], test[1]); got.Code != 404 {
			t.Fatal("wrong event binding", test, got.Code)
		}
	}
	if got := get(o, "c", "event_seq", "0"); got.Code != 400 {
		t.Fatal("ignored event selector", got.Code)
	}
	sessions.AgentRegistry().BindSessionReader(func(api.Scope, string, string) bool { return false })
	if got := get(o, "c", "event_seq", seq); got.Code != 403 {
		t.Fatal("download survived grant loss", got.Code)
	}
	if got := get(o, "c"); got.Code != 403 {
		t.Fatal("preview survived grant loss", got.Code)
	}
}

func TestCallMediaEmptyVADTurnsReleaseAudio(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "t", UserID: "u"}
	repo := store.NewMemory()
	_, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	archive := artifacts.NewMemoryWithSessions(repo)
	model, client := newCallTaskWire(), newCallTaskWire()
	h, err := engine.NewProfileFixture(engine.Config{Store: repo, Artifacts: archive,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	media := calls.NewMedia(owner, session.ID, "test-room", providers.Voice, true, archive)
	done := make(chan error, 1)
	go func() {
		done <- (engine.StreamDriver{Harness: h}).Run(ctx, engine.CallRequest{CallID: "test-room", Owner: owner, SessionID: session.ID, Mode: providers.Voice, SyncCallContext: true, Media: media}, client)
	}()
	defer func() { cancel(); <-done }()
	var want []byte
	for i := 0; i <= 12; i++ {
		id := fmt.Sprint(i)
		want = bytes.Repeat([]byte{byte(i + 1), 0}, 24)
		client.in <- providers.RealtimeEvent{Kind: providers.AudioChunk, Data: want}
		waitCallEvent(t, ctx, model, providers.AudioChunk)
		model.in <- providers.RealtimeEvent{Kind: providers.SpeechStart, Role: api.User, TurnID: id, Offset: time.Duration(i) * time.Millisecond}
		model.in <- providers.RealtimeEvent{Kind: providers.SpeechEnd, Role: api.User, TurnID: id, Offset: time.Duration(i+1) * time.Millisecond}
		switch {
		case i == 12:
			model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: id, Text: "heard"}
		case i%2 == 0:
			model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: id}
		default:
			model.in <- providers.RealtimeEvent{Kind: providers.UserTurnDiscarded, Role: api.User, TurnID: id}
		}
		waitCallEvent(t, ctx, client, providers.SpeechEnd)
	}
	waitCallEvent(t, ctx, client, providers.TranscriptFinal)
	for {
		events, err := repo.History(ctx, owner, session.ID, 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) > 0 {
			if len(events) != 1 || events[0].Text != "heard" || len(events[0].Media) != 1 {
				t.Fatal("unexpected archived turns", events)
			}
			scope := artifacts.CallScope{Owner: owner, SessionID: session.ID, CallID: "test-room", TurnID: "12", Role: api.User}
			_, wav, err := archive.ReadCall(ctx, scope, events[0].Media[0].URI)
			if err != nil || len(wav) < 44 || !bytes.Equal(wav[44:], want) {
				t.Fatal("lost speech or archived noise", err)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func callWAV(pcm []byte) []byte { return calls.WAV(pcm) }
