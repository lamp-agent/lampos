package providers

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestScriptedOfflineMicrophoneToolsAndInterruption(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p := NewScriptedLoopback()
	session, err := p.Open(ctx, RealtimeOptions{Mode: Voice, ServerVAD: true,
		Tools: []ToolDefinition{{Name: "current_time", Parameters: []byte(`{"type":"object"}`)}}})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	send := func(e RealtimeEvent) {
		t.Helper()
		if err := session.Send(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	next := func(kind MediaKind) RealtimeEvent {
		t.Helper()
		got, err := session.Receive(ctx)
		if err != nil || got.Kind != kind {
			t.Fatalf("got %v/%v, want %v", got.Kind, err, kind)
		}
		return got
	}
	if err := session.Send(ctx, RealtimeEvent{Kind: VideoFrame}); err == nil {
		t.Fatal("video before enable")
	}
	send(RealtimeEvent{Kind: SetMode, Mode: Video})
	send(RealtimeEvent{Kind: VideoFrame, Data: []byte("fixture")})
	send(RealtimeEvent{Kind: AudioChunk, Data: []byte{0xff, 0x7f}})
	user := next(SpeechStart)
	next(TranscriptDelta)
	send(RealtimeEvent{Kind: AudioChunk, Data: make([]byte, 9600)})
	next(SpeechEnd)
	final := next(TranscriptFinal)
	if final.TurnID != user.TurnID || final.Role != api.User || final.Text == "" {
		t.Fatal(final)
	}
	call := next(ToolCallReady).ToolCall
	if call == nil || call.Name != "current_time" {
		t.Fatal(call)
	}
	send(RealtimeEvent{Kind: ToolResultSubmit, ToolResult: &ToolResult{CallID: call.ID, Output: []byte(`{"utc":"fixture"}`)}})
	next(TranscriptDelta)
	audio := next(AudioChunk)
	if len(audio.Data) == 0 || audio.Format.SampleRateHz != 24000 || audio.ResponseID == "" {
		t.Fatal("invalid fixture audio")
	}
	send(RealtimeEvent{Kind: Interrupt, TurnID: audio.TurnID, ResponseID: audio.ResponseID, Offset: 50 * time.Millisecond})
	cut := next(Interrupt)
	if cut.TurnID != audio.TurnID {
		t.Fatal(cut)
	}
	send(RealtimeEvent{Kind: Announce, Text: "task complete"})
	part := next(TranscriptDelta)
	if part.Text != "task complete" || part.TurnID == cut.TurnID {
		t.Fatal(part)
	}
	for range 4 {
		next(AudioChunk)
	}
	next(AudioDone)
	next(TranscriptFinal)
}

func TestScriptedLoopbackSessionsIsolateEventsAndRejectUnmountedCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	call := &ToolCall{ID: "call", Name: "inspect", Arguments: "{}"}
	p := NewScriptedLoopback(RealtimeScriptStep{On: CommitAudio, Emit: []RealtimeEvent{{Kind: ToolCallReady, ToolCall: call}}},
		RealtimeScriptStep{On: ToolResultSubmit, Emit: []RealtimeEvent{{Kind: AudioChunk, Data: []byte{1, 2}}}})
	call.Name = "mutated"
	without, err := p.Open(ctx, RealtimeOptions{Mode: Voice})
	if err != nil {
		t.Fatal(err)
	}
	defer without.Close()
	if err = without.Send(ctx, RealtimeEvent{Kind: CommitAudio}); err == nil {
		t.Fatal("unmounted call emitted")
	}
	for range 2 {
		session, err := p.Open(ctx, RealtimeOptions{Mode: Voice, Tools: []ToolDefinition{{Name: "inspect"}}})
		if err != nil {
			t.Fatal(err)
		}
		if err = session.Send(ctx, RealtimeEvent{Kind: CommitAudio}); err != nil {
			t.Fatal(err)
		}
		e, err := session.Receive(ctx)
		if err != nil || e.ToolCall == nil || e.ToolCall.Name != "inspect" {
			t.Fatal(e, err)
		}
		e.ToolCall.Name = "changed"
		if err = session.Send(ctx, RealtimeEvent{Kind: ToolResultSubmit}); err != nil {
			t.Fatal(err)
		}
		e, err = session.Receive(ctx)
		if err != nil || len(e.Data) != 2 || e.Data[0] != 1 {
			t.Fatal(e, err)
		}
		e.Data[0] = 9
		wait := make(chan error, 1)
		go func() { _, err := session.Receive(ctx); wait <- err }()
		session.Close()
		if err := <-wait; !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
	}
}

func TestRealtimeRouteAssemblyAndCapacity(t *testing.T) {
	cfg := config()
	ep := func(protocol, url string) Endpoint {
		return Endpoint{Protocol: protocol, Model: "fixture", BaseURL: url, Timeout: time.Minute, MaxConcurrency: 1}
	}
	cfg.Endpoints["asr"] = ep("openai-asr", "http://asr.invalid/v1")
	cfg.Endpoints["tts"] = ep("openai-tts", "http://tts.invalid/v1")
	cfg.Endpoints["native"] = ep("openai_realtime", "wss://model.invalid/v1/realtime")
	cfg.Endpoints["gemini"] = ep("gemini-live", "")
	cfg.Endpoints["geminiAlias"] = ep("gemini_live", "wss://model.invalid")
	cfg.Endpoints["sim"] = ep("scripted-loopback", "")
	cfg.Endpoints["mod"] = Endpoint{Protocol: "composed_sts", ASR: "asr", Chat: "a", TTS: "tts", MaxConcurrency: 1, Timeout: time.Minute}
	cfg.Routes[DotRealtime] = []string{"mod", "native", "gemini", "geminiAlias", "sim"}
	if _, err := NewRegistry(cfg); err != nil {
		t.Fatal(err)
	}
	endpoints, err := NewRealtimeEndpoints(cfg, map[string]ChatProvider{"a": Loopback{}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"gemini", "geminiAlias"} {
		if endpoints[name] == nil {
			t.Fatal("missing Gemini Live factory route", name)
		}
	}
	ctx := context.Background()
	for _, name := range []string{"mod", "sim"} {
		p := endpoints[name]
		s, err := p.Open(ctx, RealtimeOptions{Mode: Voice})
		if err != nil {
			t.Fatal(name, err)
		}
		_, err = p.Open(ctx, RealtimeOptions{Mode: Voice})
		if !errors.Is(err, api.ErrQuotaExceeded) {
			t.Fatal(name, err)
		}
		s.Close()
		s, err = p.Open(ctx, RealtimeOptions{Mode: Voice})
		if err != nil {
			t.Fatal(name, err)
		}
		s.Close()
	}
	bad := cfg.Endpoints["mod"]
	bad.TTS = "asr"
	cfg.Endpoints["mod"] = bad
	if _, err := NewRegistry(cfg); err == nil {
		t.Fatal("wrong endpoint kind admitted")
	}
	if _, err := NewRealtimeEndpoints(cfg, map[string]ChatProvider{"a": Loopback{}}, nil, nil); err == nil {
		t.Fatal("factory accepted ASR as TTS")
	}
}
