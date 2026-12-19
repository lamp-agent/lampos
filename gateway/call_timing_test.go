package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallTimeToFirstAudioOnSocketAndHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	observed := 200 * time.Microsecond
	events := []providers.RealtimeEvent{{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: "assistant", Data: []byte{1, 2}, TTFA: &observed}, {Kind: providers.TranscriptFinal, Role: api.User, TurnID: "user", Text: "hello"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		peer := calls.NewSocket(c, providers.Voice, false, false)
		for _, event := range events {
			if err = peer.Send(r.Context(), event); err != nil {
				t.Errorf("send: %v", err)
				return
			}
		}
		_ = c.Close(websocket.StatusNormalClosure, "")
	}))
	defer server.Close()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	check := func(label string, payload map[string]json.RawMessage, measured bool) {
		t.Helper()
		value, ok := payload["ttfa_ms"]
		if ok != measured || ok && string(value) != "0" {
			t.Fatalf("%s: ttfa_ms=%s present=%v want present=%v", label, value, ok, measured)
		}
	}
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "call", UserID: "owner"}
	_, s, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	callID := newUUID()
	for i, event := range events {
		_, bytes, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var frame map[string]json.RawMessage
		if err = json.Unmarshal(bytes, &frame); err != nil {
			t.Fatal(err)
		}
		check("socket", frame, i == 0)
		_, err = repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), SessionID: s.ID, DotID: s.DotID, Owner: owner, Role: event.Role, Modality: api.AudioCall, Text: "a final", Call: &harness.CallTurn{CallID: callID, TurnID: event.TurnID, TTFAMs: event.TTFAMilliseconds()}}, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+s.ID+"/history", nil)
	request.SetPathValue("session_id", s.ID)
	w := httptest.NewRecorder()
	(&service{repo: repo}).history(w, request, owner)
	var rows []struct{ Call map[string]json.RawMessage }
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &rows) != nil || len(rows) != 2 {
		t.Fatalf("history %d %s", w.Code, w.Body.String())
	}
	check("history measured", rows[0].Call, true)
	check("history unmeasured", rows[1].Call, false)
}
