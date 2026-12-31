package calls

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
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

func TestLiveKitSamplingReceiptBoundary(t *testing.T) {
	ctx := t.Context()
	m := NewMedia(api.Scope{TenantID: "t", UserID: "u"}, "session", "call", providers.Video, false, nil)
	now := time.Unix(100, 0)
	m.Now = func() time.Time { return now }
	var seen []uint64
	m.visionReceipt = func(kind providers.MediaKind, sequence uint64) {
		if kind != providers.VideoFrame {
			t.Fatal("wrong receipt source")
		}
		seen = append(seen, sequence)
	}
	frame := cameraFixture(t, color.Black)
	frame.Sequence = 1
	if out, keep, err := m.Input(ctx, frame); err != nil || !keep || out.Sequence != 0 || len(seen) != 1 || seen[0] != 1 {
		t.Fatal("new frame or transport sequence crossed the wrong boundary", keep, seen, err)
	}
	frame.Sequence++
	if _, keep, err := m.Input(ctx, frame); err != nil || keep || len(seen) != 1 {
		t.Fatal("rate-limited frame acknowledged", keep, seen, err)
	}
	now = now.Add(time.Second)
	if _, keep, err := m.Input(ctx, frame); err != nil || keep || len(seen) != 2 || seen[1] != 2 {
		t.Fatal("verified duplicate must be acknowledged without another model input", keep, seen, err)
	}
	now = now.Add(time.Second)
	corrupt := frame
	corrupt.Data = corrupt.Data[:len(corrupt.Data)-6]
	if _, keep, err := m.Input(ctx, corrupt); err != nil || keep || len(seen) != 2 {
		t.Fatal("corrupt sample interrupted voice or received a receipt", keep, seen, err)
	}
	if _, keep, err := m.Input(ctx, providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{0, 0}}); err != nil || !keep {
		t.Fatal("audio stopped after a corrupt sample", err)
	}
	now = now.Add(time.Second)
	if _, keep, err := m.Input(ctx, cameraFixture(t, color.White)); err != nil || !keep || len(seen) != 3 || seen[2] != 0 {
		t.Fatal("missing VP8 heartbeat", keep, seen, err)
	}
	if err := m.SetMode(providers.Voice); err != nil {
		t.Fatal(err)
	}
	if _, keep, err := m.Input(ctx, frame); !errors.Is(err, api.ErrForbidden) || keep || len(seen) != 3 {
		t.Fatal("voice-only mode acknowledged video", keep, seen, err)
	}
}

func TestCallMediaTurnSnapshotRetryAndPrivacy(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "t", UserID: "u"}
	archive := &flakyCallArchive{Repository: artifacts.NewMemory(), failImage: true}
	m := NewMedia(o, "session", "call", providers.Video, true, archive)
	now := time.Unix(100, 0)
	m.Now = func() time.Time { return now }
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
	private := NewMedia(o, "session", "private", providers.Video, false, archive)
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
	m := NewMedia(api.Scope{TenantID: "t", UserID: "u"}, "s", "c", providers.Video, true, artifacts.NewMemory())
	first := time.Unix(123, 0)
	m.Now = func() time.Time { return first }
	if _, ok, err := m.Input(ctx, cameraFixture(t, color.Black)); !ok || err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	m.Now = func() time.Time { close(started); <-release; return first.Add(time.Second) }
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
	m := NewMedia(api.Scope{TenantID: "t", UserID: "u"}, "s", "c", providers.Voice, true, artifacts.NewMemory())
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
