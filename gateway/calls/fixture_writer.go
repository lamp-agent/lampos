package calls

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/realtime"
)

// Unlike SQL replicas, separate in-memory services do not share a canonical
// repository or writer lock. Keep each call-side batch on one bounded stream.
// Disconnect releases the runtime's normal admission, including on process loss.
type FixtureStore struct {
	contracts.Repository
	client *internalrpc.Client
}

func NewFixture(repo contracts.Repository, client *internalrpc.Client) (FixtureStore, artifacts.Store) {
	remote := FixtureStore{Repository: repo, client: client}
	return remote, memoryCallArtifacts{Store: artifacts.NewMemoryWithSessions(remote), client: client}
}

type callWriteCommand struct {
	Owner          api.Scope
	Session        string
	Event          *harness.SessionEvent
	Expected       uint64
	Compact        bool
	MutationID     string
	FinishMutation bool
}
type callWriteReply struct {
	Event   harness.SessionEvent
	Failure *internalrpc.Failure
}

type callWriterKey struct{}
type fixtureWriter struct {
	mu         sync.Mutex
	stream     *websocket.Conn
	replies    <-chan callWriteReply
	mapFailure func(internalrpc.Failure) error
}

func writeCallCommand(ctx context.Context, conn *websocket.Conn, frame any) error {
	write, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return wsjson.Write(write, conn, frame)
}

func (w *fixtureWriter) response(ctx context.Context) (harness.SessionEvent, error) {
	select {
	case <-ctx.Done():
		return harness.SessionEvent{}, ctx.Err()
	case r, ok := <-w.replies:
		if !ok {
			return harness.SessionEvent{}, errors.New("runtime call writer disconnected")
		}
		if r.Failure != nil {
			if w.mapFailure != nil {
				return harness.SessionEvent{}, w.mapFailure(*r.Failure)
			}
			return harness.SessionEvent{}, *r.Failure
		}
		return r.Event, nil
	}
}

func (s FixtureStore) WithSessionWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) error {
	if owner.Validate() != nil || id == "" || fn == nil {
		return api.ErrInvalid
	}
	token, err := s.client.WorkloadToken()
	if err != nil {
		return err
	}
	destination := "ws" + strings.TrimPrefix(s.client.Endpoint("CallWriter"), "http")
	stream, _, err := websocket.Dial(ctx, destination, &websocket.DialOptions{HTTPClient: s.client.HTTP(), HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}})
	if err != nil {
		return err
	}
	owned, cancel := context.WithCancel(ctx)
	stream.SetReadLimit(8 << 20)
	replies := make(chan callWriteReply)
	defer func() {
		cancel()
		_ = stream.CloseNow()
		// Join the sole response reader before handing the session back.
		for range replies {
		}
	}()
	writer := &fixtureWriter{stream: stream, replies: replies, mapFailure: s.client.MapFailure}
	go func() {
		defer close(replies)
		defer cancel()
		for {
			var r callWriteReply
			if wsjson.Read(owned, stream, &r) != nil {
				return
			}
			select {
			case replies <- r:
			case <-owned.Done():
				return
			}
		}
	}()
	if err = writeCallCommand(owned, stream, callWriteCommand{Owner: owner, Session: id}); err != nil {
		return err
	}
	if _, err = writer.response(owned); err != nil {
		return err
	}
	return fn(context.WithValue(owned, callWriterKey{}, writer))
}

func callWrite(ctx context.Context, cmd callWriteCommand) (harness.SessionEvent, error) {
	writer, ok := ctx.Value(callWriterKey{}).(*fixtureWriter)
	if !ok {
		return harness.SessionEvent{}, api.ErrForbidden
	}
	return writer.command(ctx, cmd)
}

func (writer *fixtureWriter) command(ctx context.Context, cmd callWriteCommand) (harness.SessionEvent, error) {
	// Parallel tool calls share one ordered response stream. Serialize the
	// request and its acknowledgement together, never the tool body.
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return harness.SessionEvent{}, err
	}
	if err := writeCallCommand(ctx, writer.stream, cmd); err != nil {
		return harness.SessionEvent{}, err
	}
	saved, err := writer.response(ctx)
	if err != nil && ctx.Err() != nil {
		// An unread response cannot be matched to any future command.
		_ = writer.stream.CloseNow()
	}
	return saved, err
}

// The memory fixture's local store has no copy of the runtime's primary.
// Fence synchronous tools through the same authenticated, session-bound
// writer as their receipts. A lost completion conservatively retains the fence.
func (s FixtureStore) BeginMutation(ctx context.Context, owner api.Scope, sid string) (func(context.Context) error, error) {
	writer, ok := ctx.Value(callWriterKey{}).(*fixtureWriter)
	if !ok {
		return nil, api.ErrForbidden
	}
	cmd := callWriteCommand{Owner: owner, Session: sid, MutationID: contracts.NewID()}
	if _, err := writer.command(ctx, cmd); err != nil {
		return nil, err
	}
	cmd.FinishMutation = true
	return func(done context.Context) error {
		_, err := writer.command(done, cmd)
		return err
	}, nil
}

func (s FixtureStore) AppendEvent(ctx context.Context, e harness.SessionEvent, expected uint64) (harness.SessionEvent, error) {
	saved, err := callWrite(ctx, callWriteCommand{Event: &e, Expected: expected})
	if err == nil && (saved.ID != e.ID || saved.Owner != e.Owner || saved.SessionID != e.SessionID || saved.DotID != e.DotID || saved.Seq == 0) {
		err = api.ErrForbidden
	}
	return saved, err
}

func (s FixtureStore) Compact(ctx context.Context, _ harness.Session, _ engine.HarnessProfile) error {
	_, err := callWrite(ctx, callWriteCommand{Compact: true})
	return err
}

func (s Runtime) ServeFixtureWriter(w http.ResponseWriter, r *http.Request) {
	stream, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer stream.CloseNow()
	stream.SetReadLimit(8 << 20)
	ctx, cancel := context.WithTimeout(r.Context(), realtime.MaxCallDuration)
	defer cancel()
	var open callWriteCommand
	if err := wsjson.Read(ctx, stream, &open); err != nil {
		return
	}
	respond := func(saved harness.SessionEvent, cause error) error {
		reply := callWriteReply{Event: saved}
		if cause != nil {
			reply.Failure = s.Failure(cause)
		}
		return writeCallCommand(ctx, stream, reply)
	}
	session, err := s.Repo.Get(ctx, open.Owner, open.Session)
	if err == nil && session.Kind != harness.Primary {
		err = api.ErrForbidden
	}
	if err != nil {
		_ = respond(harness.SessionEvent{}, err)
		return
	}
	err = s.Admission.WithSessionWrite(ctx, open.Owner, open.Session, func(owned context.Context) error {
		if err := respond(harness.SessionEvent{}, nil); err != nil {
			return err
		}
		// No writer can finish another writer's mutation, even on the same
		// session or if a client repeats an operation identifier.
		prefix := "call:" + contracts.NewID() + ":"
		for {
			var cmd callWriteCommand
			if err := wsjson.Read(owned, stream, &cmd); err != nil {
				return err
			}
			current, err := s.Repo.Get(owned, open.Owner, open.Session)
			var saved harness.SessionEvent
			if err == nil {
				switch {
				case cmd.MutationID != "" || cmd.FinishMutation:
					switch {
					case cmd.Owner != open.Owner || cmd.Session != open.Session:
						err = api.ErrForbidden
					case len(cmd.MutationID) != 36 || cmd.Event != nil || cmd.Compact || cmd.Expected != 0:
						err = api.ErrInvalid
					case cmd.FinishMutation:
						err = s.Repo.FinishJobMutation(owned, open.Owner, open.Session, prefix+cmd.MutationID)
					default:
						err = s.Repo.BeginJobMutation(owned, open.Owner, open.Session, prefix+cmd.MutationID)
					}
				case cmd.Compact && cmd.Event == nil:
					if s.Compact != nil {
						var profile engine.HarnessProfile
						profile, err = s.Kernel.ResolveExecutionSpec(owned, current, engine.RunOverrides{})
						if err == nil {
							err = s.Compact(owned, current, profile)
						}
					}
				case !cmd.Compact && cmd.Event != nil:
					e := *cmd.Event
					// An absent json.RawMessage is encoded as JSON null on the wire.
					if bytes.Equal(e.Tool, []byte("null")) {
						e.Tool = nil
					}
					if err = s.validateCallWrite(owned, current, e); err == nil {
						saved, err = s.Repo.AppendEvent(owned, e, cmd.Expected)
					}
				default:
					err = api.ErrInvalid
				}
			}
			if err := respond(saved, err); err != nil {
				return err
			}
		}
	})
	if err != nil {
		_ = respond(harness.SessionEvent{}, err)
	}
}

func (s Runtime) validateCallWrite(ctx context.Context, p harness.Session, e harness.SessionEvent) error {
	if p.Kind != harness.Primary || e.Owner != p.Owner || e.DotID != p.DotID || e.SessionID != p.ID || e.InputTokens != 0 || e.OutputTokens != 0 || e.CachedPromptTokens != 0 || e.CoveredThrough != 0 {
		return api.ErrForbidden
	}
	switch e.Modality {
	case api.AudioCall, api.VideoCall:
		if e.Call == nil || len(e.Tool) != 0 || (e.Role != api.User && e.Role != api.Assistant) || strings.TrimSpace(e.Text) == "" {
			return api.ErrInvalid
		}
		for _, media := range e.Media {
			reader, ok := s.Artifacts.(interface {
				ValidateCallReference(context.Context, artifacts.CallScope, api.Attachment) error
			})
			if !ok {
				return api.ErrForbidden
			}
			if err := reader.ValidateCallReference(ctx, artifacts.CallScope{Owner: p.Owner, SessionID: p.ID, CallID: e.Call.CallID, TurnID: e.Call.TurnID, Role: e.Role}, media); err != nil {
				return err
			}
		}
	case api.SystemEvent:
		if e.Role != api.System || e.Text != "Call requested task delegation" || e.Call != nil || len(e.Tool)+len(e.Media) != 0 {
			return api.ErrForbidden
		}
	case api.ToolUse:
		if (e.Role != api.Tool && e.Role != api.Assistant) || e.Call != nil || e.Text != "" || len(e.Media) != 0 {
			return api.ErrForbidden
		}
	default:
		return api.ErrForbidden
	}
	return nil
}
