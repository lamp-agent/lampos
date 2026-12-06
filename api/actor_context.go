package api

import "context"

type initiatingActorKey struct{}

// WithInitiatingParticipant carries the authenticated speaker of a committed IM trigger
// across one model/tool step, including its nested Code Mode calls.
func WithInitiatingParticipant(ctx context.Context, participant Participant) context.Context {
	return context.WithValue(ctx, initiatingActorKey{}, participant)
}

func InitiatingActor(ctx context.Context) string {
	p, _ := InitiatingParticipant(ctx)
	return p.ActorID
}

func InitiatingParticipant(ctx context.Context) (Participant, bool) {
	p, ok := ctx.Value(initiatingActorKey{}).(Participant)
	return p, ok
}
