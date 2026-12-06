package realtime

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type testASR func(context.Context, []byte, int) (string, error)

func (f testASR) Transcribe(ctx context.Context, b []byte, n int) (string, error) {
	return f(ctx, b, n)
}

type testChat func(context.Context, model.ChatRequest, func(model.ChatDelta) error) error

func (f testChat) Stream(ctx context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) error {
	return f(ctx, q, emit)
}

type testVoice struct{}

func (testVoice) Synthesize(ctx context.Context, _, _ string, emit func([]byte) error) error {
	return emit([]byte{1, 0})
}

func openTurnSession(t *testing.T, asr Transcriber, chat ChatStreamer) (context.Context, model.RealtimeSession) {
	t.Helper()
	p, err := NewComposed(asr, chat, testVoice{}, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	s, err := p.Open(ctx, model.RealtimeOptions{Mode: model.Voice})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); s.Close() })
	return ctx, s
}

func manualAudio(t *testing.T, ctx context.Context, s model.RealtimeSession, b byte) {
	t.Helper()
	for _, e := range []model.RealtimeEvent{{Kind: model.AudioChunk, Data: []byte{b, 0}}, {Kind: model.CommitAudio}} {
		if err := s.Send(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOverlappingRecognitionKeepsBothUtterancesInOrder(t *testing.T) {
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{})
	asr := testASR(func(ctx context.Context, b []byte, _ int) (string, error) {
		if b[0] == 1 {
			close(firstStarted)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-releaseFirst:
			}
			return "first", nil
		}
		return "second", nil
	})
	var requests atomic.Int32
	chat := testChat(func(_ context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) error {
		requests.Add(1)
		if len(q.Messages) != 2 || q.Messages[0].Parts[0].Text != "first" || q.Messages[1].Parts[0].Text != "second" {
			t.Errorf("ordered recognition history: %#v", q.Messages)
		}
		return emit(model.ChatDelta{Text: "Done.", FinishReason: "stop"})
	})
	ctx, s := openTurnSession(t, asr, chat)
	manualAudio(t, ctx, s, 1)
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-firstStarted:
	}
	manualAudio(t, ctx, s, 2)
	close(releaseFirst)
	var finals []string
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.TranscriptFinal && e.Role == api.User {
			finals = append(finals, e.Text)
		}
		if e.Kind == model.AudioDone {
			break
		}
	}
	if requests.Load() != 1 || len(finals) != 2 || finals[0] != "first" || finals[1] != "second" {
		t.Fatalf("requests %d finals %q", requests.Load(), finals)
	}
}

func TestComposedToolBatchPreservesOrderAndDispatchesOnce(t *testing.T) {
	calls := []model.ToolCall{{ID: "a", Name: "lookup_a", Arguments: "{}"}, {ID: "b", Name: "lookup_b", Arguments: "{}"}}
	var steps atomic.Int32
	asr := testASR(func(context.Context, []byte, int) (string, error) { return "check", nil })
	chat := testChat(func(_ context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) error {
		if steps.Add(1) == 1 {
			return emit(model.ChatDelta{FinishReason: "tool_calls", ToolCalls: calls})
		}
		if len(q.Messages) != 4 || len(q.Messages[1].ToolCalls) != 2 || q.Messages[2].ToolCallID != "a" || q.Messages[3].ToolCallID != "b" ||
			q.Messages[2].Parts[0].Text != `"first"` || q.Messages[3].Parts[0].Text != `"second"` {
			t.Errorf("unexpected tool conversation: %#v", q.Messages)
		}
		return emit(model.ChatDelta{FinishReason: "stop", Text: "Finished."})
	})
	ctx, s := openTurnSession(t, asr, chat)
	manualAudio(t, ctx, s, 1)
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind != model.ToolBatchReady {
			continue
		}
		if len(e.ToolCalls) != 2 || e.ToolCalls[0] != calls[0] || e.ToolCalls[1] != calls[1] {
			t.Fatal(e)
		}
		break
	}
	send := func(id, value string) error {
		b, _ := json.Marshal(value)
		return s.Send(ctx, model.RealtimeEvent{Kind: model.ToolResultSubmit, ToolResult: &model.ToolResult{CallID: id, Output: b}})
	}
	for _, item := range [][2]string{{"b", "second"}, {"b", "second"}, {"a", "first"}, {"a", "first"}} {
		if err := send(item[0], item[1]); err != nil {
			t.Fatal(err)
		}
	}
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.AudioDone {
			break
		}
	}
	if steps.Load() != 2 {
		t.Fatal(steps.Load())
	}
}

func TestComposedDeferredCutCalibratesPriorAnswerBeforeNextChat(t *testing.T) {
	var requests atomic.Int32
	asr := testASR(func(context.Context, []byte, int) (string, error) { return "question", nil })
	chat := testChat(func(_ context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) error {
		if requests.Add(1) == 2 {
			if len(q.Messages) != 3 || q.Messages[1].Role != api.Assistant || q.Messages[1].Parts[0].Text != "heard [interrupted]" {
				t.Errorf("next chat received uncalibrated history: %#v", q.Messages)
			}
		}
		return emit(model.ChatDelta{Text: "First sentence. An unheard sentence.", FinishReason: "stop"})
	})
	ctx, s := openTurnSession(t, asr, chat)
	manualAudio(t, ctx, s, 1)
	var cut model.RealtimeEvent
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.AudioDone {
			cut = model.RealtimeEvent{Kind: model.Interrupt, TurnID: e.TurnID, ResponseID: e.ResponseID, CancelOnly: true}
			break
		}
	}
	if err := s.Send(ctx, cut); err != nil {
		t.Fatal(err)
	}
	manualAudio(t, ctx, s, 2)
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.TranscriptFinal && e.Role == api.User {
			break
		}
	}
	if requests.Load() != 1 {
		t.Fatal("started chat before playback calibration")
	}
	cut.CancelOnly = false
	cut.Text = "heard [interrupted]"
	if err := s.Send(ctx, cut); err != nil {
		t.Fatal(err)
	}
	cut.Text = "late extended prefix"
	if err := s.Send(ctx, cut); err != nil {
		t.Fatal(err)
	}
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.AudioDone && e.TurnID != cut.TurnID {
			break
		}
	}
	if requests.Load() != 2 {
		t.Fatal(requests.Load())
	}
}

func TestSentencePrefixUsesActualAudioBoundaries(t *testing.T) {
	sentences := []model.SpokenSentence{{Start: 0, Text: "非常慢。"}, {Start: 8 * time.Second, Text: "瞬间就能说完的后文。"}}
	for _, tc := range []struct {
		played time.Duration
		want   string
	}{
		{0, ""}, {4 * time.Second, "非常"}, {8 * time.Second, "非常慢。"}, {9 * time.Second, "非常慢。瞬间就能说"},
		{20 * time.Second, "非常慢。瞬间就能说完的后文。"},
	} {
		if got := model.SentencePrefix(sentences, 10*time.Second, tc.played); got != tc.want {
			t.Errorf("at %v got %q want %q", tc.played, got, tc.want)
		}
	}
}

func TestComposedLateToolResultKeepsItsOriginalTurn(t *testing.T) {
	var count atomic.Int32
	chat := testChat(func(_ context.Context, q model.ChatRequest, emit func(model.ChatDelta) error) error {
		if count.Add(1) == 1 {
			return emit(model.ChatDelta{FinishReason: "tool_calls", ToolCalls: []model.ToolCall{{ID: "slow", Name: "read", Arguments: "{}"}}})
		}
		if len(q.Messages) != 4 || q.Messages[0].Parts[0].Text != "first" || len(q.Messages[1].ToolCalls) != 1 ||
			q.Messages[2].ToolCallID != "slow" || q.Messages[2].Parts[0].Text != "masked" || q.Messages[3].Parts[0].Text != "second" {
			t.Errorf("late tool receipt misplaced in model memory: %#v", q.Messages)
		}
		return emit(model.ChatDelta{Text: "Done.", FinishReason: "stop"})
	})
	asr := testASR(func(_ context.Context, pcm []byte, _ int) (string, error) {
		if pcm[0] == 1 {
			return "first", nil
		}
		return "second", nil
	})
	p, _ := NewComposed(asr, chat, testVoice{}, "")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	s, err := p.Open(ctx, model.RealtimeOptions{Mode: model.Voice, RequireTurnAck: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := s.(model.RealtimeTurnAcknowledger)
	first, second := "", ""
	manualAudio(t, ctx, s, 1)
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.TranscriptFinal && e.Role == api.User {
			first = e.TurnID
			if err := ack.AcknowledgeUserTurn(ctx, first); err != nil {
				t.Fatal(err)
			}
		}
		if e.Kind == model.ToolCallReady {
			break
		}
	}
	manualAudio(t, ctx, s, 2)
	for second == "" {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.TranscriptFinal && e.Role == api.User && e.TurnID != first {
			second = e.TurnID
		}
	}
	if err := s.Send(ctx, model.RealtimeEvent{Kind: model.ToolResultSubmit, ToolResult: &model.ToolResult{CallID: "slow", Output: json.RawMessage(`"raw"`)}}); err != nil {
		t.Fatal(err)
	}
	editor := s.(model.RealtimeHistoryEditor)
	if err := editor.ReplaceToolOutputs(ctx, []model.ToolOutputEdit{{CallID: "slow", Text: "masked"}}); err != nil {
		t.Fatal(err)
	}
	if err := ack.AcknowledgeUserTurn(ctx, second); err != nil {
		t.Fatal(err)
	}
	for {
		e, err := s.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == model.AudioDone {
			break
		}
	}
	if count.Load() != 2 {
		t.Fatal(count.Load())
	}
}
