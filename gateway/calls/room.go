package calls

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

type Ticket struct {
	Owner       api.Scope `json:"owner"`
	SessionID   string    `json:"session_id"`
	CallID      string    `json:"call_id"`
	Vision      bool      `json:"vision"`
	Managed     bool      `json:"managed,omitempty"`
	Sync        *bool     `json:"sync,omitempty"`
	BinaryAudio bool      `json:"binary_audio,omitempty"`
	LiveKit     bool      `json:"livekit,omitempty"`
	ActiveUntil int64     `json:"active_until_ms,omitempty"`
	Expires     int64     `json:"exp"`
}

func (t Ticket) Mode() providers.CallMode {
	if t.Vision {
		return providers.Video
	}
	return providers.Voice
}

func (t Ticket) ActiveDeadline() time.Time {
	now := time.Now()
	limit := now.Add(realtime.MaxCallDuration)
	if t.ActiveUntil > 0 {
		return now.Add(min(time.Until(time.UnixMilli(t.ActiveUntil)), realtime.MaxCallDuration))
	}
	return limit
}

func LeaveRoom(rooms *realtime.Rooms, ticket Ticket) {
	done, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_ = rooms.Leave(done, ticket.Owner, ticket.CallID)
}

func WatchRoom(ctx context.Context, cancel context.CancelFunc, rooms *realtime.Rooms, ticket Ticket) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		rooms.Watch(ctx, cancel, ticket.Owner, ticket.CallID)
	}()
	return func() { cancel(); <-done }
}
