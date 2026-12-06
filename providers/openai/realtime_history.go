package openai

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"

	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type outputKey struct {
	seedIndex int
	callID    string
}

type outputItem struct {
	id, previous string
}

type outputHistory struct {
	sequence atomic.Uint64
	// Protected by the session mutex. The output text itself stays upstream.
	items   map[outputKey]outputItem
	unknown map[string]outputKey
}

func (s *realtimeSession) nextHistoryID() string {
	return "lamp_" + strconv.FormatUint(s.history.sequence.Add(1), 36)
}

func (s *realtimeSession) insertAfter(ctx context.Context, item object, previous string) error {
	event := object{"type": "conversation.item.create", "item": item}
	if previous != "" {
		event["previous_item_id"] = previous
	}
	return wsjson.Write(ctx, s.conn, event)
}

func (s *realtimeSession) rememberOutput(key outputKey, id, previous string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.history.items == nil {
		s.history.items = make(map[outputKey]outputItem)
	}
	s.history.items[key] = outputItem{id, previous}
	if previous == "" {
		if s.history.unknown == nil {
			s.history.unknown = make(map[string]outputKey)
		}
		s.history.unknown[id] = key
	}
}

// Compatible peers may omit item IDs in response.done. The create acknowledgement
// gives us the authoritative predecessor of an output appended in that case.
func (s *realtimeSession) observeOutput(id string, previous *string) {
	// A live output always follows its function call. An acknowledgement that
	// omits the predecessor cannot safely be used to move it to the root.
	if previous == nil || *previous == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.history.unknown[id]
	if !ok {
		return
	}
	s.history.items[key] = outputItem{id, *previous}
	delete(s.history.unknown, id)
}

// ReplaceToolOutputs follows the session's single-sender contract. Wire errors
// from the provider are delivered by Receive, just as for other client events.
func (s *realtimeSession) ReplaceToolOutputs(ctx context.Context, edits []model.ToolOutputEdit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Validate the entire batch before changing any items.
	s.mu.Lock()
	for _, edit := range edits {
		item := s.history.items[outputKey{edit.SeedIndex, edit.CallID}]
		if item.id == "" || item.previous == "" {
			s.mu.Unlock()
			return errors.New("realtime tool output or its predecessor is unknown")
		}
	}
	s.mu.Unlock()
	for _, edit := range edits {
		key := outputKey{edit.SeedIndex, edit.CallID}
		s.mu.Lock()
		item := s.history.items[key]
		s.mu.Unlock()
		if err := wsjson.Write(ctx, s.conn, object{"type": "conversation.item.delete", "item_id": item.id}); err != nil {
			return err
		}
		id := s.nextHistoryID()
		replacement := object{"type": "function_call_output", "id": id, "call_id": edit.CallID, "output": edit.Text}
		if err := s.insertAfter(ctx, replacement, item.previous); err != nil {
			return err
		}
		s.mu.Lock()
		s.history.items[key] = outputItem{id, item.previous}
		// A following output, or the next result of an in-flight batch, must
		// now insert after the replacement instead of the deleted item.
		for next, linked := range s.history.items {
			if linked.previous == item.id {
				s.history.items[next] = outputItem{linked.id, id}
			}
		}
		for callID, previous := range s.anchors {
			if previous == item.id {
				s.anchors[callID] = id
			}
		}
		s.mu.Unlock()
	}
	return nil
}

var _ model.RealtimeHistoryEditor = (*realtimeSession)(nil)
