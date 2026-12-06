package realtime

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestSpeechWarmupFiltersEventsAndDoesNotBlockMedia(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	stopped := make(chan struct{}, 1)
	notify := NewSpeechWarmup(ctx, func(hint context.Context) {
		calls.Add(1)
		if _, ok := hint.Deadline(); !ok {
			t.Error("unbounded prewarm request")
		}
		started <- struct{}{}
		<-hint.Done()
		stopped <- struct{}{}
	})
	if notify(providers.AudioChunk, api.User, "turn") || notify(providers.TranscriptDelta, api.User, "turn") ||
		notify(providers.SpeechEnd, api.User, "turn") || notify(providers.SpeechStart, api.Assistant, "turn") ||
		notify(providers.SpeechStart, api.User, "") {
		t.Fatal("non-user speech event requested prewarm")
	}
	var media sync.WaitGroup
	for range 20 {
		media.Add(1)
		go func() { defer media.Done(); notify(providers.SpeechStart, api.User, "turn") }()
	}
	done := make(chan struct{})
	go func() { media.Wait(); close(done) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no speech-start prewarm")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("VAD was blocked by the RPC")
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("hangup did not cancel prewarm")
	}
	if notify(providers.SpeechStart, api.User, "next") || calls.Load() != 1 {
		t.Fatalf("warmup calls: %d", calls.Load())
	}
}
