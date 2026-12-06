package realtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"image/jpeg"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/livekit/protocol/livekit"
	lklogger "github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/opus"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"
	"golang.org/x/image/vp8"
)

const LiveKitTopic = "lamp.v1"

// LiveKitPacket carries either decoded track media or a control message from
// the one participant authorized for the call.
type LiveKitPacket struct {
	Media providers.RealtimeEvent
	Data  []byte
}

type LiveKitMediaTransport interface {
	Receive(context.Context) (LiveKitPacket, error)
	PublishData(context.Context, []byte) error
	PublishAudio(context.Context, []byte, time.Time) error
	Close() error
}

type LiveKitDialer func(context.Context, string, string, string) (LiveKitMediaTransport, error)

const liveKitSampleRate = 24000

var liveKitPCM = providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: liveKitSampleRate, Channels: 1}

type liveKitTransport struct {
	room        *lksdk.Room
	track       *lksdk.LocalTrack
	encoder     *liveKitAudioEncoder
	identity    string
	ctx         context.Context
	cancel      context.CancelFunc
	inputs      chan LiveKitPacket
	videoQueued atomic.Bool
	mu          sync.Mutex
	sid         string
	closing     bool
	tracks      map[livekit.TrackSource]int
	wg          sync.WaitGroup
	close       sync.Once
}

// DialLiveKit joins the SFU with the server participant's room-scoped JWT.
func DialLiveKit(ctx context.Context, url, token, identity string) (LiveKitMediaTransport, error) {
	enc, err := newLiveKitAudioEncoder()
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	t := &liveKitTransport{identity: identity, ctx: life, cancel: cancel, encoder: enc,
		inputs: make(chan LiveKitPacket, 128), tracks: make(map[livekit.TrackSource]int)}
	cb := lksdk.NewRoomCallback()
	cb.OnDisconnected = cancel
	cb.OnParticipantDisconnected = func(p *lksdk.RemoteParticipant) {
		if p.Identity() == identity {
			cancel()
		}
	}
	cb.OnTrackPublished = func(pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
		if t.accept(p) && supportedSource(pub.Source()) {
			if err := pub.SetSubscribed(true); err != nil {
				cancel()
			}
		}
	}
	cb.OnTrackSubscribed = t.subscribe
	cb.OnDataPacket = func(packet lksdk.DataPacket, from lksdk.DataReceiveParams) {
		data, ok := packet.(*lksdk.UserDataPacket)
		if ok && data.Topic == LiveKitTopic && len(data.Payload) <= 2048 && t.accept(from.Sender) {
			t.push(LiveKitPacket{Data: bytes.Clone(data.Payload)}, false)
		}
	}
	t.room = lksdk.NewRoom(cb)
	// SDK diagnostics can include signaling responses and participant metadata.
	t.room.SetLogger(lklogger.LogRLogger{})
	// Only subscribe to the explicitly scoped user's supported track sources.
	if err := t.room.JoinWithToken(url, token, lksdk.WithAutoSubscribe(false), lksdk.WithDisableRegionDiscovery()); err != nil {
		_ = t.Close()
		return nil, err
	}
	if err := life.Err(); err != nil {
		_ = t.Close()
		return nil, err
	}
	t.track, err = lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1"})
	if err == nil {
		t.track.SetLogger(lklogger.LogRLogger{})
		_, err = t.room.LocalParticipant.PublishTrack(t.track, &lksdk.TrackPublicationOptions{Name: "lamp-agent-audio", Source: livekit.TrackSource_MICROPHONE})
	}
	if err != nil || life.Err() != nil {
		_ = t.Close()
		if err == nil {
			err = life.Err()
		}
		return nil, err
	}
	return t, nil
}

func supportedSource(source livekit.TrackSource) bool {
	return source == livekit.TrackSource_MICROPHONE || source == livekit.TrackSource_CAMERA || source == livekit.TrackSource_SCREEN_SHARE
}

func (t *liveKitTransport) accept(p *lksdk.RemoteParticipant) bool {
	if p == nil || p.Identity() != t.identity {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sid == "" {
		t.sid = p.SID()
	}
	// A replacement session using the same identity cannot inherit the bridge.
	if t.sid != p.SID() {
		t.cancel()
		return false
	}
	return !t.closing
}

func (t *liveKitTransport) subscribe(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
	if !t.accept(p) || !supportedSource(pub.Source()) {
		return
	}
	source := pub.Source()
	t.mu.Lock()
	if t.closing || t.tracks[source] >= 2 {
		t.mu.Unlock()
		return
	}
	t.tracks[source]++
	t.wg.Add(1)
	t.mu.Unlock()
	go func() {
		defer t.wg.Done()
		defer func() {
			t.mu.Lock()
			t.tracks[source]--
			t.mu.Unlock()
		}()
		switch {
		case source == livekit.TrackSource_MICROPHONE && strings.EqualFold(track.Codec().MimeType, webrtc.MimeTypeOpus):
			t.readAudio(track)
		case source != livekit.TrackSource_MICROPHONE && strings.EqualFold(track.Codec().MimeType, webrtc.MimeTypeVP8):
			t.readVideo(track, p, source)
		}
	}()
}

func (t *liveKitTransport) push(p LiveKitPacket, video bool) {
	if video && !t.videoQueued.CompareAndSwap(false, true) {
		return
	}
	select {
	case <-t.ctx.Done():
	case t.inputs <- p:
		return
	default:
		if !video {
			t.cancel()
		}
	}
	if video {
		t.videoQueued.Store(false)
	}
}

func (t *liveKitTransport) readAudio(track *webrtc.TrackRemote) {
	decoder, err := opus.NewDecoderWithOutput(liveKitSampleRate, 1)
	if err != nil {
		t.cancel()
		return
	}
	buf := make([]int16, liveKitSampleRate*120/1000)
	// Reorder a short burst without adding a fixed wall-clock input delay.
	b := samplebuilder.New(8, &codecs.OpusPacket{}, 48000)
	for t.ctx.Err() == nil {
		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		b.Push(packet)
		for sample := b.Pop(); sample != nil; sample = b.Pop() {
			n, err := decoder.DecodeToInt16(sample.Data, buf)
			if err != nil || n == 0 {
				continue
			}
			pcm := make([]byte, n*2)
			for i, v := range buf[:n] {
				binary.LittleEndian.PutUint16(pcm[i*2:], uint16(v))
			}
			t.push(LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.AudioChunk, Data: pcm, Format: liveKitPCM}}, false)
		}
	}
}

func (t *liveKitTransport) readVideo(track *webrtc.TrackRemote, p *lksdk.RemoteParticipant, source livekit.TrackSource) {
	kind := providers.VideoFrame
	if source == livekit.TrackSource_SCREEN_SHARE {
		kind = providers.ScreenFrame
	}
	b := samplebuilder.New(32, &codecs.VP8Packet{}, 90000)
	var lastPLI, lastSample time.Time
	for t.ctx.Err() == nil {
		if time.Since(lastPLI) >= time.Second {
			p.WritePLI(track.SSRC())
			lastPLI = time.Now()
		}
		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		b.Push(packet)
		for sample := b.Pop(); sample != nil; sample = b.Pop() {
			if time.Since(lastSample) < 500*time.Millisecond || t.videoQueued.Load() {
				continue
			}
			if raw := liveKitJPEG(sample.Data); raw != nil {
				lastSample = time.Now()
				t.push(LiveKitPacket{Media: providers.RealtimeEvent{Kind: kind, Data: raw, Format: providers.MediaFormat{MIME: "image/jpeg"}}}, true)
			}
		}
	}
}

func liveKitJPEG(raw []byte) []byte {
	if len(raw) < 10 || len(raw) > 1<<20 || raw[0]&1 != 0 {
		return nil
	}
	dec := vp8.NewDecoder()
	dec.Init(bytes.NewReader(raw), len(raw))
	header, err := dec.DecodeFrameHeader()
	if err != nil || header.Width > 1920 || header.Height > 1080 || header.Width <= 0 || header.Height <= 0 {
		return nil
	}
	frame, err := dec.DecodeFrame()
	if err != nil {
		return nil
	}
	var jpg bytes.Buffer
	if jpeg.Encode(&jpg, frame, &jpeg.Options{Quality: 72}) != nil || jpg.Len() > 1<<20 {
		return nil
	}
	return jpg.Bytes()
}

func (t *liveKitTransport) Receive(ctx context.Context) (LiveKitPacket, error) {
	select {
	case <-ctx.Done():
		return LiveKitPacket{}, ctx.Err()
	case <-t.ctx.Done():
		return LiveKitPacket{}, io.EOF
	case p := <-t.inputs:
		if p.Media.Kind == providers.VideoFrame || p.Media.Kind == providers.ScreenFrame {
			t.videoQueued.Store(false)
		}
		return p, nil
	}
}

func (t *liveKitTransport) PublishData(ctx context.Context, raw []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return io.EOF
	}
	return t.room.LocalParticipant.PublishDataPacket(&lksdk.UserDataPacket{Payload: raw, Topic: LiveKitTopic},
		lksdk.WithDataPublishReliable(true), lksdk.WithDataPublishDestination([]string{t.identity}))
}

func (t *liveKitTransport) PublishAudio(ctx context.Context, pcm []byte, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return io.EOF
	}
	var buf [1275]byte
	n, err := t.encoder.encode(pcm, buf[:])
	if err != nil {
		return err
	}
	return t.track.WriteSample(media.Sample{Data: buf[:n], Duration: 20 * time.Millisecond, Timestamp: at}, nil)
}

type liveKitAudioEncoder struct {
	opus     *opus.Encoder
	previous float32
	primed   bool
}

func newLiveKitAudioEncoder() (*liveKitAudioEncoder, error) {
	enc, err := opus.NewEncoder(opus.WithChannels(1), opus.WithBitrate(32000), opus.WithApplication(opus.ApplicationVoIP))
	if err != nil {
		return nil, err
	}
	return &liveKitAudioEncoder{opus: enc}, nil
}

func (e *liveKitAudioEncoder) encode(pcm, out []byte) (int, error) {
	if len(pcm) != liveKitSampleRate*2/50 {
		return 0, api.ErrInvalid
	}
	// The provider emits 24 kHz mono. The Opus encoder accepts 48 kHz
	// frames, so interpolate between samples across packet boundaries.
	var upsampled [960]float32
	for i := 0; i < len(pcm); i += 2 {
		current := float32(int16(binary.LittleEndian.Uint16(pcm[i:]))) / 32768
		if !e.primed {
			e.previous, e.primed = current, true
		}
		upsampled[i], upsampled[i+1] = (e.previous+current)*0.5, current
		e.previous = current
	}
	return e.opus.EncodeFloat32(upsampled[:], out)
}

func (t *liveKitTransport) Close() error {
	t.close.Do(func() {
		t.mu.Lock()
		t.closing = true
		t.mu.Unlock()
		t.cancel()
		t.room.Disconnect()
		t.wg.Wait()
	})
	return nil
}
