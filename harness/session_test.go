package harness

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func primary(t *testing.T) Session {
	t.Helper()
	s, e := Bootstrap(Dot{"dot", api.Scope{TenantID: "t", UserID: "u"}}, "p")
	if e != nil {
		t.Fatal(e)
	}
	return s
}

func TestPrimaryAndSpawn(t *testing.T) {
	p := primary(t)
	if !errors.Is(p.CanDelete(), api.ErrForbidden) {
		t.Fatal("primary deletion")
	}
	d := Dot{ID: p.DotID, Owner: p.Owner}
	if _, e := Manual(d, "other", Primary); !errors.Is(e, api.ErrForbidden) {
		t.Fatal(e)
	}
	sub, e := Manual(d, "task", Task)
	if e != nil || sub.CanDelete() != nil {
		t.Fatal(sub, e)
	}
	p.LastSeq = 2
	origin := SessionEvent{ID: "e", DotID: p.DotID, Owner: p.Owner, SessionID: p.ID, Seq: 2}
	s, e := Spawn(p, origin, "child")
	if e != nil || s.ParentSessionID != "p" || s.SpawnedFromEventID != "e" {
		t.Fatal(s, e)
	}
	for _, edit := range []func(*SessionEvent){func(e *SessionEvent) {
		e.Seq = 3
	}, func(e *SessionEvent) {
		e.SessionID = "other"
	}, func(e *SessionEvent) {
		e.Owner.TenantID = "other"
	}, func(e *SessionEvent) {
		e.DotID = "other"
	}} {
		bad := origin
		edit(&bad)
		if _, err := Spawn(p, bad, "child"); err == nil {
			t.Fatal("accepted invalid origin")
		}
	}
}

func TestMultimodalSequence(t *testing.T) {
	s := primary(t)
	for _, m := range []api.Modality{api.Text, api.Image, api.AudioCall, api.VideoCall, api.ToolUse, api.Summary, api.SystemEvent} {
		e := SessionEvent{ID: "e", DotID: s.DotID, Owner: s.Owner, SessionID: s.ID, Seq: s.LastSeq + 1, Modality: m, Role: api.User, Text: "hello"}
		switch m {
		case api.Summary:
			e.Role = api.System
		case api.Image:
			e.Media = []api.Attachment{{URI: "s3://media/i", MIME: "image/png"}}
		case api.ToolUse:
			e.Tool = json.RawMessage(`{"name":"clock"}`)
		case api.AudioCall, api.VideoCall:
			e.Call = &CallTurn{CallID: "call", TurnID: "turn"}
		}
		if err := e.ValidateNext(s); err != nil {
			t.Fatal(m, err)
		}
		e.Seq++
		if !errors.Is(e.ValidateNext(s), api.ErrConflict) {
			t.Fatal("gap accepted")
		}
		s.LastSeq++
		e.Seq--
		if !errors.Is(e.ValidateNext(s), api.ErrConflict) {
			t.Fatal("replay accepted")
		}
	}
}

func TestCallTurnIdentityFitsPersistentHistory(t *testing.T) {
	s := primary(t)
	e := SessionEvent{ID: "e", DotID: s.DotID, Owner: s.Owner, SessionID: s.ID, Seq: s.LastSeq + 1, Role: api.User, Modality: api.AudioCall, Text: "spoken", Call: &CallTurn{CallID: "c"}}
	for _, id := range []string{strings.Repeat("界", 129), "one\x00two", string([]byte{0xff})} {
		e.Call.TurnID = id
		if !errors.Is(e.ValidateNext(s), api.ErrInvalid) {
			t.Fatalf("accepted %q", id)
		}
	}
	e.Call.TurnID = strings.Repeat("界", 128)
	if err := e.ValidateNext(s); err != nil {
		t.Fatal(err)
	}
}
