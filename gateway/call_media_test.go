package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type flakyCallArchive struct {
	*artifacts.Repository
	failImage bool
	puts      []artifacts.Reference
}

func (s *flakyCallArchive) PutCall(ctx context.Context, scope artifacts.CallScope, mime string, data []byte) (artifacts.Reference, error) {
	if s.failImage && mime == "image/jpeg" {
		s.failImage = false
		return artifacts.Reference{}, io.ErrUnexpectedEOF
	}
	ref, err := s.Repository.PutCall(ctx, scope, mime, data)
	s.puts = append(s.puts, ref)
	return ref, err
}

func cameraFixture(t *testing.T, c color.Color) providers.RealtimeEvent {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	draw.Draw(img, img.Bounds(), image.NewUniform(c), image.Point{}, draw.Src)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, nil); err != nil {
		t.Fatal(err)
	}
	return providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: buf.Bytes()}
}

func TestCallMediaTurnSnapshotRetryAndPrivacy(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "t", UserID: "u"}
	archive := &flakyCallArchive{Repository: artifacts.NewMemory(), failImage: true}
	m := newCallMedia(o, "session", "call", providers.Video, true, archive)
	now := time.Unix(100, 0)
	m.now = func() time.Time { return now }
	input := func(e providers.RealtimeEvent) providers.RealtimeEvent {
		t.Helper()
		out, ok, err := m.Input(ctx, e)
		if !ok || err != nil {
			t.Fatal(e.Kind, ok, err)
		}
		return out
	}
	observe := func(e providers.RealtimeEvent) {
		t.Helper()
		if err := m.Observe(e); err != nil {
			t.Fatal(e.Kind, err)
		}
	}
	firstFrame := input(cameraFixture(t, color.Black))
	first := bytes.Repeat([]byte{1, 0}, 240)
	second := bytes.Repeat([]byte{2, 0}, 240)
	input(providers.RealtimeEvent{Kind: providers.AudioChunk, Data: first})
	input(providers.RealtimeEvent{Kind: providers.AudioChunk, Data: second})
	now = now.Add(time.Second)
	input(cameraFixture(t, color.White))
	observe(providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "u1", Offset: 10 * time.Millisecond})
	observe(providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "u2", Offset: 20 * time.Millisecond})
	if _, err := m.Attachments(ctx, "u1", api.User, nil); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("upload failure", err)
	}
	refs, err := m.Attachments(ctx, "u1", api.User, nil)
	if err != nil || len(refs) != 2 || len(archive.puts) != 3 || archive.puts[0] != archive.puts[1] {
		t.Fatal("retry", refs, err)
	}
	scope := artifacts.CallScope{Owner: o, SessionID: "session", CallID: "call", TurnID: "u1", Role: api.User}
	_, wav, err := archive.ReadCall(ctx, scope, refs[0].URI)
	if err != nil || !bytes.HasPrefix(wav, []byte("RIFF")) || !bytes.Equal(wav[44:], first) {
		t.Fatal("user PCM leaked across turns", err)
	}
	_, jpg, err := archive.ReadCall(ctx, scope, refs[1].URI)
	if err != nil || !bytes.Equal(jpg, firstFrame.Data) {
		t.Fatal("attached a later frame", err)
	}
	m.Committed("u1", api.User)
	again, err := m.Attachments(ctx, "u1", api.User, nil)
	if err != nil || len(again) != 2 || again[0] != refs[0] || again[1] != refs[1] || len(archive.puts) != 3 {
		t.Fatal("acknowledged duplicate", err)
	}
	for _, mutate := range []func(*artifacts.CallScope){
		func(c *artifacts.CallScope) { c.Owner.TenantID = "other" },
		func(c *artifacts.CallScope) { c.Owner.UserID = "other" },
		func(c *artifacts.CallScope) { c.SessionID = "other" },
		func(c *artifacts.CallScope) { c.CallID = "other" },
		func(c *artifacts.CallScope) { c.TurnID = "other" },
		func(c *artifacts.CallScope) { c.Role = api.Assistant },
	} {
		wrong := scope
		mutate(&wrong)
		if _, raw, err := archive.ReadCall(ctx, wrong, refs[1].URI); err == nil || len(raw) != 0 {
			t.Fatal("scope leak")
		}
	}
	if _, err := archive.Read(ctx, o, "session", artifacts.ReadRequest{URI: refs[1].URI}); err == nil {
		t.Fatal("generic tool read bypassed call scope")
	}
	if err := archive.ValidateCallReference(ctx, scope, api.Attachment{URI: refs[1].URI, MIME: "audio/wav"}); err == nil {
		t.Fatal("forged MIME accepted")
	}
	if err := m.SetMode(providers.Voice); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := m.Input(ctx, cameraFixture(t, color.White)); ok || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("voice frame", ok, err)
	}
	if err := m.SetMode(providers.Video); err != nil {
		t.Fatal(err)
	}
	observe(providers.RealtimeEvent{Kind: providers.TranscriptFinal, TurnID: "u3", Role: api.User})
	if refs, err := m.Attachments(ctx, "u3", api.User, nil); len(refs) != 0 || err != nil {
		t.Fatal("old frame survived mode change", refs, err)
	}
	private := newCallMedia(o, "session", "private", providers.Video, false, archive)
	if _, ok, err := private.Input(ctx, cameraFixture(t, color.Black)); !ok || err != nil {
		t.Fatal("private video", err)
	}
	if _, _, err := private.Input(ctx, providers.RealtimeEvent{Kind: providers.AudioChunk, Data: first}); err != nil {
		t.Fatal(err)
	}
	if err := private.Observe(providers.RealtimeEvent{Kind: providers.TranscriptFinal, TurnID: "p", Role: api.User}); err != nil {
		t.Fatal(err)
	}
	if refs, err := private.Attachments(ctx, "p", api.User, nil); err != nil || len(refs) != 0 || len(private.input) != 0 || len(archive.puts) != 3 {
		t.Fatal("private media persisted", err)
	}
}

func TestCallMediaPlayedAudioAndSplitRead(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "one", UserID: "alex"}
	repo := artifacts.NewMemory()
	m := newCallMedia(o, "s", "c", providers.Voice, true, repo)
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
	rt := &service{roles: Roles{Harness: true}, artifacts: repo, internalToken: token}
	mux := http.NewServeMux()
	rt.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{brain: brain}
	get := func(owner api.Scope, callID string) *httptest.ResponseRecorder {
		values := url.Values{"uri": {refs[0].URI}, "session_id": {"s"}, "turn_id": {"a"}, "role": {"assistant"}}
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
}

func TestCallMediaFractionalPCMOffset(t *testing.T) {
	for _, samples := range []int64{1, 23, 24, 25, 24123, 2879999} {
		offset := time.Duration(samples) * time.Second / callPCMRate
		if got := pcmOffset(offset); got != samples*2 {
			t.Fatalf("%d samples mapped to %d bytes", samples, got)
		}
	}
}

func TestCallMediaVisionProducerDoesNotBlockVAD(t *testing.T) {
	ctx := t.Context()
	m := newCallMedia(api.Scope{TenantID: "t", UserID: "u"}, "s", "c", providers.Video, true, artifacts.NewMemory())
	first := time.Unix(123, 0)
	m.now = func() time.Time { return first }
	if _, ok, err := m.Input(ctx, cameraFixture(t, color.Black)); !ok || err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	m.now = func() time.Time { close(started); <-release; return first.Add(time.Second) }
	frame := cameraFixture(t, color.White)
	produced := make(chan error, 1)
	go func() { _, _, err := m.Input(ctx, frame); produced <- err }()
	<-started
	sealed := make(chan error, 1)
	go func() { sealed <- m.Observe(providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "user"}) }()
	select {
	case err := <-sealed:
		close(release)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("frame processing blocked a VAD boundary")
	}
	if err := <-produced; err != nil {
		t.Fatal(err)
	}
}

func TestCallMediaVoiceTurnDoesNotAcquireCameraMidSpeech(t *testing.T) {
	ctx := t.Context()
	m := newCallMedia(api.Scope{TenantID: "t", UserID: "u"}, "s", "c", providers.Voice, true, artifacts.NewMemory())
	if err := m.Observe(providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "voice", Mode: providers.Voice}); err != nil {
		t.Fatal(err)
	}
	if err := m.SetMode(providers.Video); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := m.Input(ctx, cameraFixture(t, color.Black)); !ok || err != nil {
		t.Fatal(err)
	}
	if err := m.Observe(providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "voice", Mode: providers.Video}); err != nil {
		t.Fatal(err)
	}
	refs, err := m.Attachments(ctx, "voice", api.User, nil)
	if len(refs) != 0 || err != nil {
		t.Fatalf("voice turn acquired video attachment: %v, %v", refs, err)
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
	media := newCallMedia(owner, session.ID, "test-room", providers.Voice, true, archive)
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
