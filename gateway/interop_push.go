package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/pkg/outbox"
)

// The caller has already authorized the task through the same gate as
// tasks/get. Use the external task ID and the resolved internal run together.
func (s *service) interopPush(ctx context.Context, c interop.Caller, task interop.Task, r interop.Request) (interop.Reply, error) {
	var reply interop.Reply
	if !c.PushEnabled || c.Protocol != "a2a" || s.db == nil || s.config.Storage.Driver != "postgres" || task.RunID == "" || task.SessionID == "" || task.ID == "" {
		return reply, api.ErrForbidden
	}
	p := outbox.Postgres{DB: s.db}
	t := outbox.PushTask{ScopeKey: c.Key(), TaskID: task.ID, RunID: task.RunID, SessionID: task.SessionID}
	var endpoint string
	var err error
	switch r.Action {
	case interop.PushGet:
		endpoint, err = p.PushEndpoint(ctx, t)
	case interop.PushSet:
		var key []byte
		if r.Push != nil {
			if r.Push.URL == "" || r.Push.Token == "" {
				return reply, api.ErrInvalid
			}
			endpoint, key = r.Push.URL, []byte(r.Push.Token)
		}
		err = p.SetPush(ctx, t, endpoint, key)
	default:
		return reply, api.ErrInvalid
	}
	if err != nil {
		return reply, err
	}
	reply.Task = task
	if endpoint != "" {
		reply.Push = &interop.PushConfig{URL: endpoint}
	}
	return reply, nil
}
