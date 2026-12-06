package realtime_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
)

func TestComposedTraceIncludesASRChatAndSpeechWithOneFirstAudio(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-realtime", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	f := composedFixture{
		chat: func(w http.ResponseWriter, _ *http.Request) {
			chatChunk(w, "One. Two.")
			chatDone(w)
		},
		speech: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "audio/pcm")
			_, _ = w.Write([]byte{1, 2})
		},
	}
	ctx, s := f.open(t, model.RealtimeOptions{Mode: model.Voice})
	sessionSend(t, ctx, s, testWave(40, 20000))
	sessionSend(t, ctx, s, model.RealtimeEvent{Kind: model.CommitAudio})
	first := receiveUntil(t, ctx, s, model.AudioChunk, api.Assistant)
	receiveUntil(t, ctx, s, model.AudioDone, api.Assistant)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var responseID trace.SpanID
	var parents []trace.SpanID
	names := map[string]int{}
	hooks := map[string]int{}
	for _, span := range p.Recorder.Ended() {
		names[span.Name()]++
		if span.Name() == "realtime.response" {
			responseID = span.SpanContext().SpanID()
			if events := span.Events(); len(events) != 1 || events[0].Name != "gen_ai.first_token" {
				t.Fatal("missing or repeated first-audio event")
			}
		} else if span.Name() == "lamp.plugin.call" {
			for _, a := range span.Attributes() {
				if a.Key == "lamp.plugin.hook" {
					hooks[a.Value.AsString()]++
				}
			}
		} else {
			parents = append(parents, span.Parent().SpanID())
		}
	}
	if hooks["open"] != 1 || hooks["send"] < 2 || hooks["receive"] < 2 || hooks["close_session"] != 1 {
		t.Fatalf("missing realtime plugin spans: %v", hooks)
	}
	if !responseID.IsValid() || names["realtime.transcribe"] != 1 || names["chat"] != 1 || names["generate_media"] != 2 {
		t.Fatalf("composed spans=%v", names)
	}
	for _, parent := range parents {
		if parent != responseID {
			t.Fatal("composed provider outside generation span")
		}
	}
	var data metricdata.ResourceMetrics
	if err := p.Reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "lamp_realtime_ttfa_ms" {
				continue
			}
			points := m.Data.(metricdata.Histogram[float64]).DataPoints
			if first.TTFA == nil || len(points) != 1 || points[0].Count != 1 || points[0].Sum != float64(*first.TTFA)/float64(time.Millisecond) {
				t.Fatalf("first audio %s, measured %v", first.TTFA, points)
			}
			return
		}
	}
	t.Fatal("missing TTFA histogram")
}
