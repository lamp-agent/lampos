// Package realtime coordinates client media tracks independently of model protocols.
package realtime

import (
	"context"
	"fmt"
	"strings"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type Room struct {
	ID, DotID, PrimarySessionID string
	Owner api.Scope
	Mode providers.CallMode
}

type Bridge interface {
	Pump(context.Context, Room, providers.RealtimeSession) error
}

type RoomCoordinator interface {
	Join(context.Context, Room) (string, error)
	Leave(context.Context, api.Scope, string) error
}

type FinalTurn struct {
	Room Room
	TurnID, Text string
	Role api.Role
	Modality api.Modality
}
// Sink commits exactly once by session, call, turn and role; it allocates sequence in storage.
type TurnSink interface {
	AppendFinal(context.Context, FinalTurn) error
}

type CallContextSynchronizer interface {
	Sync(context.Context, Room, providers.RealtimeEvent) error
}

type Synchronizer struct {
	Enabled bool
	Sink TurnSink
}

func (s Synchronizer) Sync(ctx context.Context, r Room, e providers.RealtimeEvent) error {
	if !s.Enabled || e.Kind != providers.TranscriptFinal {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Owner.Validate(); err != nil {
		return err
	}
	if r.ID == "" || r.DotID == "" || r.PrimarySessionID == "" || e.TurnID == "" || strings.TrimSpace(e.Text) == "" || (e.Role != api.User && e.Role != api.Assistant) {
		return fmt.Errorf("%w: incomplete call turn", api.ErrInvalid)
	}
	modality := api.AudioCall
	switch r.Mode {
		case providers.Video: modality = api.VideoCall
		case providers.Voice: default: return fmt.Errorf("%w: call mode", api.ErrInvalid)
	}
	if s.Sink == nil {
		return fmt.Errorf("%w: transcript sink", api.ErrInvalid)
	}
	return s.Sink.AppendFinal(ctx, FinalTurn{r, e.TurnID, e.Text, e.Role, modality})
}

// HistorySource returns an authorized primary context in the provider-neutral representation.
type HistorySource interface {
	PrimaryHistory(context.Context, api.Scope, string, string) ([]providers.Message, error)
}

func OpenCall(ctx context.Context, r Room, syncContext bool, history HistorySource, p providers.RealtimeProvider, opt providers.RealtimeOptions) (providers.RealtimeSession, error) {
	if err := r.Owner.Validate(); err != nil {
		return nil, err
	}
	if p == nil || r.ID == "" || r.DotID == "" || r.PrimarySessionID == "" || (r.Mode != providers.Voice && r.Mode != providers.Video) {
		return nil, fmt.Errorf("%w: call room or provider", api.ErrInvalid)
	}
	opt.Mode = r.Mode
	opt.Context = nil
	if syncContext {
		if history == nil {
			return nil, fmt.Errorf("%w: call history source", api.ErrInvalid)
		}
		messages, err := history.PrimaryHistory(ctx, r.Owner, r.DotID, r.PrimarySessionID)
		if err != nil {
			return nil, fmt.Errorf("seed call context: %w", err)
		}
		opt.Context = messages
	}
	return p.Open(ctx, opt)
}
