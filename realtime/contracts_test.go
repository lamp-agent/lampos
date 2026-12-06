package realtime

import (
	"context"
	"testing"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type capture struct {
	turns []FinalTurn
}

func (c *capture) AppendFinal(ctx context.Context, t FinalTurn) error {
	c.turns = append(c.turns, t)
	return nil
}

func TestFinalTurnSync(t *testing.T) {
	c := &capture{}
	s := Synchronizer{Sink: c}
	r := Room{"call", "dot", "primary", api.Scope{TenantID: "t", UserID: "u"}, providers.Video}
	e := providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "1", Text: "hi"}
	if err := s.Sync(context.Background(), r, e); err != nil {
		t.Fatal(err)
	}
	s.Enabled = true
	e.Kind = providers.TranscriptDelta
	if err := s.Sync(context.Background(), r, e); err != nil {
		t.Fatal(err)
	}
	if len(c.turns) != 0 {
		t.Fatal("partial or disabled transcript persisted")
	}
	e.Kind = providers.TranscriptFinal
	if err := s.Sync(context.Background(), r, e); err != nil || len(c.turns) != 1 || c.turns[0].Modality != api.VideoCall {
		t.Fatal(c.turns, err)
	}
}
