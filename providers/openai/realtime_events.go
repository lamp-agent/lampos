package openai

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

type upstreamEvent struct {
	Type   string `json:"type"`
	ItemID string `json:"item_id"`
	Item   struct {
		ID string `json:"id"`
	} `json:"item"`
	Previous     *string `json:"previous_item_id"`
	ResponseID   string  `json:"response_id"`
	OutputIndex  int     `json:"output_index"`
	ContentIndex int     `json:"content_index"`
	AudioStartMS int64   `json:"audio_start_ms"`
	AudioEndMS   int64   `json:"audio_end_ms"`
	Delta        string  `json:"delta"`
	Transcript   string  `json:"transcript"`
	Text         string  `json:"text"`
	Error        struct {
		Code    string `json:"code"`
		EventID string `json:"event_id"`
	} `json:"error"`
	Response json.RawMessage `json:"response"`
}

type upstreamResponse struct {
	ID     string         `json:"id"`
	Status string         `json:"status"`
	Usage  *realtimeUsage `json:"usage"`
	Output []struct {
		ID        string `json:"id"`
		Type      string `json:"type"`
		Status    string `json:"status"`
		CallID    string `json:"call_id"`
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"output"`
}

type responseDigest [sha256.Size]byte

// Argument fragments have no durable action until response.done. Keep their
// pressure detector scoped to the response and output item while they arrive.
type realtimeArgumentKey struct {
	response responseDigest
	item     responseDigest
	index    int
}

type argumentStreams map[realtimeArgumentKey]*boundary.ToolArgumentStream

func (s *realtimeSession) inspectArguments(w upstreamEvent) error {
	if w.Delta == "" {
		return nil
	}
	if w.ResponseID == "" || w.OutputIndex < 0 || w.OutputIndex >= 128 {
		return errors.New("invalid realtime tool stream identity")
	}
	key := realtimeArgumentKey{sha256.Sum256([]byte(w.ResponseID)), sha256.Sum256([]byte(w.ItemID)), w.OutputIndex}
	b := s.arguments[key]
	if b == nil {
		if len(s.arguments) >= 128 {
			return errors.New("too many active realtime tool streams")
		}
		if s.arguments == nil {
			s.arguments = make(argumentStreams)
		}
		b = new(boundary.ToolArgumentStream)
		s.arguments[key] = b
	}
	return b.Feed(w.Delta)
}

// Keep fixed-size receipts for the lifetime of the call. Ending an unusually
// long call at the limit preserves replay protection for even its first turn.
const maxCompletedResponses = 4096

func responseFingerprint(raw json.RawMessage) (responseDigest, error) {
	// The event envelope may have a new event_id on redelivery. Compare the
	// entire response payload, independent of JSON whitespace or key order.
	var value map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return responseDigest{}, err
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return responseDigest{}, err
	}
	return sha256.Sum256(canonical), nil
}

func (e upstreamEvent) upstreamError() error {
	return fmt.Errorf("realtime provider error (%s)", e.Error.Code)
}

func (s *realtimeSession) Receive(ctx context.Context) (model.RealtimeEvent, error) {
	for {
		if err := ctx.Err(); err != nil {
			return model.RealtimeEvent{}, err
		}
		if len(s.ready) > 0 {
			e := s.ready[0]
			s.ready[0] = model.RealtimeEvent{}
			s.ready = s.ready[1:]
			if e.Kind == responseUsageReceipt {
				exhausted, err := s.reconcileResponse(ctx)
				if err != nil {
					return model.RealtimeEvent{}, err
				}
				if exhausted {
					s.ready = nil
					return model.RealtimeEvent{Kind: model.QuotaExhausted, Text: "quota_exceeded"}, nil
				}
				continue
			}
			if e.Role == api.Assistant && e.Kind != model.Interrupt {
				s.mu.Lock()
				cancelled := s.playout.cancelled(e.ResponseID)
				s.mu.Unlock()
				if cancelled {
					continue
				}
			}
			return e, nil
		}
		var wire upstreamEvent
		if err := wsjson.Read(ctx, s.conn, &wire); err != nil {
			return model.RealtimeEvent{}, err
		}
		if err := s.handle(wire); err != nil {
			if errors.Is(err, boundary.ErrDegenerateOutput) || errors.Is(err, boundary.ErrToolArguments) {
				_ = s.Close()
			}
			return model.RealtimeEvent{}, err
		}
	}
}

func (s *realtimeSession) handle(w upstreamEvent) error {
	// Some compatible servers omit response_id on deltas. An already-known
	// item's identity takes precedence over a newer active generation.
	if w.ResponseID == "" && w.ItemID != "" && strings.HasPrefix(w.Type, "response.") {
		s.mu.Lock()
		if part := s.playout.part(w.ItemID, w.ContentIndex); part != nil && part.response != "" {
			w.ResponseID = part.response
		} else {
			w.ResponseID = s.playout.active
		}
		s.mu.Unlock()
	}
	e := model.RealtimeEvent{TurnID: w.ItemID, ResponseID: w.ResponseID, ContentIndex: w.ContentIndex}
	if w.ResponseID != "" {
		s.mu.Lock()
		_, done := s.completed[sha256.Sum256([]byte(w.ResponseID))]
		ignore := done || s.playout.cancelled(w.ResponseID)
		s.mu.Unlock()
		if ignore && strings.HasPrefix(w.Type, "response.") && w.Type != "response.done" {
			return nil
		}
	}
	switch w.Type {
	case "response.created":
		var response struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(w.Response, &response); err != nil || response.ID == "" {
			return errors.New("missing realtime response identity")
		}
		s.mu.Lock()
		if _, done := s.completed[sha256.Sum256([]byte(response.ID))]; !done && s.playout.active != response.ID {
			if s.budget != nil {
				if err := s.budget.observeResponse(response.ID); err != nil {
					s.mu.Unlock()
					return err
				}
			}
			s.playout.active = response.ID
			s.beginResponseSpan(sha256.Sum256([]byte(response.ID)))
			s.playout.started = time.Now()
		}
		s.mu.Unlock()
		return nil
	case "conversation.item.added", "conversation.item.created", "conversation.item.done":
		s.observeOutput(w.Item.ID, w.Previous)
		return nil
	case "error":
		if s.cancelRace(w) {
			return nil
		}
		return w.upstreamError()
	case "input_audio_buffer.speech_started":
		e.Kind, e.Role, e.Offset = model.SpeechStart, api.User, time.Duration(w.AudioStartMS)*time.Millisecond
	case "input_audio_buffer.speech_stopped":
		e.Kind, e.Role, e.Offset = model.SpeechEnd, api.User, time.Duration(w.AudioEndMS)*time.Millisecond
	case "response.output_audio.delta", "response.audio.delta":
		data, err := base64.StdEncoding.DecodeString(w.Delta)
		if err != nil {
			return fmt.Errorf("decode realtime audio: %w", err)
		}
		if len(data) == 0 || (s.audioOut.MIME == "audio/pcm" && len(data)%2 != 0) {
			return errors.New("invalid upstream realtime audio")
		}
		e.Kind, e.Role, e.Data = model.AudioChunk, api.Assistant, data
		e.Format = s.audioOut
		if err := s.recordPart(&e, true); err != nil {
			return err
		}
	case "response.output_audio.done", "response.audio.done":
		e.Kind, e.Role = model.AudioDone, api.Assistant
		if err := s.recordPart(&e, true); err != nil {
			return err
		}
	case "conversation.item.input_audio_transcription.delta":
		e.Kind, e.Role, e.Text = model.TranscriptDelta, api.User, w.Delta
	case "conversation.item.input_audio_transcription.completed":
		e.Kind, e.Role, e.Text = model.TranscriptFinal, api.User, w.Transcript
		if strings.TrimSpace(e.Text) == "" {
			e.Kind, e.Text = model.UserTurnDiscarded, ""
		}
	case "response.output_audio_transcript.delta", "response.output_text.delta", "response.audio_transcript.delta", "response.text.delta":
		e.Kind, e.Role, e.Text = model.TranscriptDelta, api.Assistant, w.Delta
		if err := s.recordPart(&e, w.Type == "response.output_audio_transcript.delta" || w.Type == "response.audio_transcript.delta"); err != nil {
			return err
		}
	case "response.function_call_arguments.delta":
		return s.inspectArguments(w)
	case "response.output_audio_transcript.done", "response.output_text.done", "response.audio_transcript.done", "response.text.done":
		e.Kind, e.Role, e.Text = model.TranscriptFinal, api.Assistant, w.Transcript
		if w.Type == "response.output_text.done" || w.Type == "response.text.done" {
			e.Text = w.Text
		}
		// The upstream emits a final transcript even for cancelled responses. Commit
		// assistant turns only after the response reports successful completion.
		if w.ResponseID == "" {
			return errors.New("missing realtime response ID")
		}
		if err := s.recordPart(&e, w.Type == "response.output_audio_transcript.done" || w.Type == "response.audio_transcript.done"); err != nil {
			return err
		}
		s.finals[w.ResponseID] = append(s.finals[w.ResponseID], e)
		return nil
	case "response.done":
		return s.finishResponse(w.Response)
	case "conversation.item.input_audio_transcription.failed":
		// Input transcription is independent of the native audio response.
		// Release only this item's capture when no transcript will arrive.
		if e.TurnID == "" {
			return errors.New("missing failed transcription item")
		}
		e.Kind, e.Role = model.UserTurnDiscarded, api.User
	default:
		// Session lifecycle, intermediate function arguments and rate limit telemetry
		// have no corresponding committed event.
		return nil
	}
	s.ready = append(s.ready, e)
	return nil
}

// A cancellation receipt may arrive after the next response has started.
// Keep the spans separate and bound pending entries by the playout window.
func (s *realtimeSession) beginResponseSpan(id responseDigest) trace.Span {
	if s.responses == nil || s.callCtx.Err() != nil {
		return nil
	}
	if span := s.responses[id]; span != nil {
		return span
	}
	if len(s.responses) >= len(s.playout.cancels) {
		return nil
	}
	_, span := telemetry.StartGenAI(s.callCtx, "chat", "openai", s.modelName)
	s.responses[id] = span
	return span
}

// Telemetry fields are optional and do not affect conversation validation.
func (s *realtimeSession) endResponseSpan(key responseDigest, raw json.RawMessage, err error) {
	span := s.beginResponseSpan(key)
	if span == nil {
		return
	}
	delete(s.responses, key)
	defer telemetry.End(span, err)
	var receipt struct {
		Model  string         `json:"model"`
		Status string         `json:"status"`
		Usage  *realtimeUsage `json:"usage"`
	}
	if json.Unmarshal(raw, &receipt) != nil {
		return
	}
	telemetry.Response(span, receipt.Model, receipt.Status)
	if u := receipt.Usage; u != nil {
		usage := u.tokens()
		if usage.ValidateAfter(model.Usage{}) == nil {
			telemetry.RecordUsage(trace.ContextWithSpan(s.callCtx, span), span, u.Input, u.Details.Cached, u.Output)
		}
	}
}

func (s *realtimeSession) finishResponse(raw json.RawMessage) (err error) {
	var response upstreamResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return fmt.Errorf("decode completed realtime response: %w", err)
	}
	id := response.ID
	if id == "" {
		return errors.New("missing realtime response ID")
	}
	transcripts := s.finals[id]
	delete(s.finals, id)
	key := sha256.Sum256([]byte(id))
	for k := range s.arguments {
		if k.response == key {
			delete(s.arguments, k)
		}
	}
	digest, err := responseFingerprint(raw)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous, ok := s.completed[key]; ok {
		if previous != digest {
			return errors.New("replayed realtime response changed")
		}
		return nil
	}
	if len(s.completed) >= maxCompletedResponses {
		return errors.New("maximum completed realtime responses per session reached")
	}
	if s.responses != nil {
		defer func() { s.endResponseSpan(key, raw, err) }()
	}
	if s.completed == nil {
		s.completed = make(map[responseDigest]responseDigest)
	}
	receipt := func(failed bool) {
		if s.budget != nil {
			s.budget.usage, s.budget.failed = response.Usage, failed
			s.ready = append(s.ready, model.RealtimeEvent{Kind: responseUsageReceipt})
		}
	}
	if s.budget != nil {
		if err := s.budget.observeResponse(id); err != nil {
			return err
		}
	}
	if s.playout.active == id {
		s.playout.active = ""
		s.playout.started = time.Time{}
	}
	if response.Status == "cancelled" || (response.Status == "completed" && s.playout.cancelled(id)) {
		s.completed[key] = digest
		e := model.RealtimeEvent{Kind: model.Interrupt, ResponseID: id, Role: api.Assistant}
		for i := range len(s.playout.parts) {
			part := s.playout.parts[(s.playout.nextPart+len(s.playout.parts)-1-i)%len(s.playout.parts)]
			if part.response == id {
				e.TurnID, e.ContentIndex = part.item, part.index
				break
			}
		}
		s.ready = append(s.ready, e)
		receipt(false)
		return nil
	}
	if response.Status != "completed" {
		if s.budget != nil {
			s.completed[key] = digest
			if response.Status == "incomplete" {
				s.ready = append(s.ready, transcripts...)
			}
			receipt(response.Status != "incomplete")
			return nil
		}
		return fmt.Errorf("realtime response ended with status %q", response.Status)
	}
	var calls []model.ToolCall
	batch := make(map[string]bool)
	for _, out := range response.Output {
		if out.Type != "function_call" {
			continue
		}
		if (out.Status != "" && out.Status != "completed") || out.CallID == "" || out.Name == "" || batch[out.CallID] {
			return errors.New("incomplete or duplicate realtime tool call")
		}
		batch[out.CallID] = true
		calls = append(calls, model.ToolCall{ID: out.CallID, Name: out.Name, Arguments: out.Arguments})
	}
	for callID := range batch {
		if s.toolBatches[callID] != nil || s.history.items[outputKey{0, callID}].id != "" {
			return errors.New("reused realtime tool call ID in a distinct response")
		}
	}
	for callID := range batch {
		s.toolBatches[callID] = batch
		if s.anchors == nil {
			s.anchors = make(map[string]string)
		}
		if n := len(response.Output); n > 0 {
			s.anchors[callID] = response.Output[n-1].ID
		}
	}
	s.completed[key] = digest
	s.ready = append(s.ready, transcripts...)
	receipt(false)
	if len(calls) == 1 {
		s.ready = append(s.ready, model.RealtimeEvent{Kind: model.ToolCallReady, TurnID: id, ResponseID: id, Role: api.Assistant, ToolCall: &calls[0]})
	} else if len(calls) > 1 {
		s.ready = append(s.ready, model.RealtimeEvent{Kind: model.ToolBatchReady, TurnID: id, ResponseID: id, Role: api.Assistant, ToolCalls: calls})
	}
	return nil
}
