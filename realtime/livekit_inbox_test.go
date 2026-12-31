package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/providers"
	"github.com/livekit/protocol/livekit"
)

func liveKitTestTransport(t *testing.T) *liveKitTransport {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &liveKitTransport{ctx: ctx, cancel: cancel, inputs: newLiveKitInbox(), identity: "caller"}
}

func TestLiveKitBackpressureKeepsLatestMediaAndPrioritizesInterrupt(t *testing.T) {
	tr := liveKitTestTransport(t)
	audio := LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.AudioChunk, Data: make([]byte, 960)}}
	for i := 0; i < 600; i++ {
		tr.push(audio)
		tr.push(LiveKitPacket{Data: []byte(fmt.Sprintf(`{"type":"client.playback","turn_id":"turn","played_audio_ms":%d}`, i))})
		tr.push(LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.ScreenFrame, Data: []byte{byte(i)}}})
	}
	interrupt := []byte(`{"type":"client.barge_in","turn_id":"turn","played_audio_ms":599}`)
	tr.push(LiveKitPacket{Data: interrupt})
	if tr.ctx.Err() != nil || len(tr.inputs.audio) != 20 || len(tr.inputs.controls) != 2 {
		t.Fatalf("overflow canceled call or exceeded budget: audio %d controls %d", len(tr.inputs.audio), len(tr.inputs.controls))
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	first, err := tr.Receive(ctx)
	if err != nil || !bytes.Contains(first.Data, []byte(`"played_audio_ms":599`)) {
		t.Fatal("latest playout marker missing", err)
	}
	next, err := tr.Receive(ctx)
	if err != nil || !bytes.Equal(next.Data, interrupt) {
		t.Fatal("media delayed interrupt", err)
	}
	if p := tr.inputs.video.packet; p.Media.Kind != providers.ScreenFrame || !bytes.Equal(p.Media.Data, []byte{599 % 256}) {
		t.Fatal("latest visual sample missing")
	}
	if _, ok := tr.inputs.pop(time.Now().Add(3 * time.Second)); ok {
		t.Fatal("stale media survived")
	}
}

func TestLiveKitCommitAndModeChangesFenceMedia(t *testing.T) {
	q := newLiveKitInbox()
	now := time.Now()
	for _, p := range []LiveKitPacket{
		{Media: providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{1}}},
		{Media: providers.RealtimeEvent{Kind: providers.VideoFrame, Data: []byte{2}}},
		{Data: []byte(`{"type":"audio.commit"}`)},
		{Data: []byte(`{"type":"client.set_mode","mode":"VOICE_ONLY"}`)},
		{Media: providers.RealtimeEvent{Kind: providers.VideoFrame, Data: []byte{3}}},
		{Media: providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{4}}},
	} {
		if !q.enqueue(p, now) {
			t.Fatal("unexpected overflow")
		}
	}
	for i, want := range []string{"1", "2", `{"type":"audio.commit"}`, `{"type":"client.set_mode","mode":"VOICE_ONLY"}`, "4"} {
		got, ok := q.pop(now)
		if !ok {
			t.Fatal("missing packet", i)
		}
		value := string(got.Data)
		if got.Media.Data != nil {
			value = fmt.Sprint(got.Media.Data[0])
		}
		if value != want {
			t.Fatalf("packet %d: want %s, got %s", i, want, value)
		}
	}
}

func TestLiveKitReserveControlsAndHonorShutdown(t *testing.T) {
	tr := liveKitTestTransport(t)
	tr.push(LiveKitPacket{Data: []byte(`{"type":"client.playback","turn_id":"turn","played_audio_ms":3}`)})
	for range liveKitControlLimit {
		tr.push(LiveKitPacket{Data: []byte(`{"type":"audio.commit"}`)})
	}
	if tr.ctx.Err() != nil {
		t.Fatal("acknowledgement consumed control reserve")
	}
	tr.push(LiveKitPacket{Data: []byte(`{"type":"audio.commit"}`)})
	if _, err := tr.Receive(t.Context()); !errors.Is(err, io.EOF) {
		t.Fatal("control overflow leaked queued packets", err)
	}
}

func TestLiveKitOptionalVideoCannotDisplaceControls(t *testing.T) {
	tr := liveKitTestTransport(t)
	for range liveKitControlLimit * 4 {
		tr.subscriptionFailed(livekit.TrackSource_CAMERA)
	}
	if len(tr.inputs.controls) != 1 {
		t.Fatal("duplicate fallback hints were not coalesced")
	}
	for range liveKitControlLimit {
		tr.push(LiveKitPacket{Data: []byte(`{"type":"audio.commit"}`)})
	}
	tr.subscriptionFailed(livekit.TrackSource_SCREEN_SHARE)
	if tr.ctx.Err() != nil {
		t.Fatal("vision failures canceled audio")
	}
	for range liveKitControlLimit {
		if p, ok := tr.inputs.pop(time.Now()); !ok || string(p.Data) != `{"type":"audio.commit"}` {
			t.Fatal("a video failure displaced a commit")
		}
	}
}

func TestLiveKitVisionReceiptsAreLatestOnly(t *testing.T) {
	tr := liveKitTestTransport(t)
	tr.receipts = make(chan liveKitVisionReceipt, 1)
	tr.QueueVisionReceipt(providers.AudioChunk, 3)
	if len(tr.receipts) != 0 {
		t.Fatal("unexpected audio receipt")
	}
	tr.QueueVisionReceipt(providers.VideoFrame, 0)
	if got := <-tr.receipts; got != (liveKitVisionReceipt{1, 1}) {
		t.Fatalf("wrong VP8 heartbeat %v", got)
	}
	for n := range 1000 {
		tr.QueueVisionReceipt(providers.VideoFrame, uint64(n)+1)
	}
	tr.QueueVisionReceipt(providers.ScreenFrame, 1<<32)
	if got := <-tr.receipts; got != (liveKitVisionReceipt{2, 2, 255, 255, 255, 255}) {
		t.Fatalf("wrong JPEG receipt %v", got)
	}
	tr.reconnecting()
	tr.QueueVisionReceipt(providers.ScreenFrame, 1)
	tr.wg.Add(1)
	go tr.sendVisionReceipts()
	tr.cancel()
	tr.wg.Wait()
}

func TestLiveKitPinsSIDAcrossReconnect(t *testing.T) {
	tr := liveKitTestTransport(t)
	if tr.acceptParticipant("other", "s") || tr.acceptParticipant("caller", "") || !tr.acceptParticipant("caller", "s") {
		t.Fatal("invalid initial participant admission")
	}
	tr.reconnecting()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(tr.writable(ctx), context.Canceled) || !tr.acceptParticipant("caller", "s") {
		t.Fatal("same participant should remain authorized with the original deadline")
	}
	if tr.acceptParticipant("caller", "new") || tr.ctx.Err() == nil {
		t.Fatal("replacement inherited original call")
	}
}

func TestLiveKitSubscriptionFailuresAreTrackSpecific(t *testing.T) {
	tr := liveKitTestTransport(t)
	for _, source := range []livekit.TrackSource{livekit.TrackSource_CAMERA, livekit.TrackSource_SCREEN_SHARE} {
		tr.subscriptionFailed(source)
		if p, ok := tr.inputs.pop(time.Now()); !ok || !p.VisionUnavailable || tr.ctx.Err() != nil {
			t.Fatal("vision-only failure must request a fallback and preserve audio")
		}
	}
	tr.subscriptionFailed(livekit.TrackSource_MICROPHONE)
	if tr.ctx.Err() == nil {
		t.Fatal("unusable microphone left the bridge active")
	}
}

func TestLiveKitConcurrentTrackDelivery(t *testing.T) {
	tr := liveKitTestTransport(t)
	var wg sync.WaitGroup
	for _, kind := range []providers.MediaKind{providers.VideoFrame, providers.AudioChunk, providers.AudioChunk} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 250 {
				tr.push(LiveKitPacket{Media: providers.RealtimeEvent{Kind: kind, Data: []byte{1, 2}}})
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 250 {
			tr.inputs.pop(time.Now())
		}
	}()
	wg.Wait()
	if tr.ctx.Err() != nil {
		t.Fatal("media pressure canceled call")
	}
}

func TestLiveKitJPEGAssemblyBoundaries(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	im := image.NewGray(image.Rect(0, 0, 240, 160))
	for i := range im.Pix {
		im.Pix[i] = byte(rng.Uint32())
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, im, nil); err != nil {
		t.Fatal(err)
	}
	jpg := buf.Bytes()
	parts := (len(jpg) + liveKitPartBytes - 1) / liveKitPartBytes
	if parts < 2 {
		t.Fatal("fixture must span packets")
	}
	part := func(n int, frame uint32, source byte) []byte {
		header := make([]byte, 7)
		binary.BigEndian.PutUint32(header, frame)
		header[4], header[5], header[6] = source, byte(n), byte(parts)
		return append(header, jpg[n*liveKitPartBytes:min(len(jpg), (n+1)*liveKitPartBytes)]...)
	}
	now := time.Now()
	var img liveKitImage
	for _, bad := range [][]byte{nil, make([]byte, liveKitPartBytes+8), part(0, 2, 3), part(1, 2, 1), {0, 0, 0, 1, 1, 0, 255, 1}} {
		if _, ok := img.append(bad, now); ok || img.data != nil {
			t.Fatal("invalid sample accepted")
		}
	}
	img.append(part(0, 1, 1), now)
	img.append(part(1, 2, 1), now)
	img.append(part(1, 1, 2), now)
	if img.next != 1 {
		t.Fatal("frames or sources mixed")
	}
	img.reset()
	if _, ok := img.append(part(1, 1, 1), now); ok {
		t.Fatal("frame crossed reconnect boundary")
	}
	q := newLiveKitInbox()
	q.image.append(part(0, 1, 1), now)
	q.enqueue(LiveKitPacket{Data: []byte(`{"type":"client.set_mode","mode":"VOICE_ONLY"}`)}, now)
	if q.image.data != nil {
		t.Fatal("partial frame survived a mode change")
	}
	q.image.append(part(0, 2, 2), now.Add(time.Second))
	if _, ok := q.image.append(part(1, 2, 2), now.Add(2*time.Second)); ok || q.image.next != 1 {
		t.Fatal("expired frame accepted another packet")
	}
	for _, source := range []byte{1, 2} {
		now = now.Add(time.Second)
		for i := 0; i < parts; i++ {
			got, ok := img.append(part(i, 7, source), now)
			if ok != (i == parts-1) {
				t.Fatal("partial frame emitted or completed frame lost", i)
			}
			if ok && (got.Media.Sequence != 8 || !bytes.Equal(got.Media.Data, jpg) || (source == 2) != (got.Media.Kind == providers.ScreenFrame)) {
				t.Fatal("frame changed")
			}
		}
		img.append(part(0, 9, source), now)
		if img.data != nil {
			t.Fatal("one frame per second limit not enforced")
		}
	}
}
