package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type eventStream struct {
	w          http.ResponseWriter
	controller *http.ResponseController
	life       *sse.Lifetime
	id         json.RawMessage
	wrote      time.Time
}

func (stream *eventStream) write(seq uint64, v any, problem *rpcError) bool {
	data := ": keepalive\n\n"
	if v != nil || problem != nil {
		b, err := json.Marshal(reply(stream.id, v, problem))
		if err != nil {
			return false
		}
		data = "data: " + string(b) + "\n\n"
		if seq > 0 {
			data = "id: " + strconv.FormatUint(seq, 10) + "\n" + data
		}
	}
	return stream.flush(data)
}

func (stream *eventStream) flush(data string) bool {
	if !stream.life.Active() {
		return false
	}
	if err := stream.controller.SetWriteDeadline(stream.life.WriteDeadline(8 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return false
	}
	// An idle HTTP/2 stream may outlast a single write timeout. Restore the
	// credential bound after every frame, including the initial header flush.
	defer stream.controller.SetWriteDeadline(stream.life.Deadline())
	if data != "" {
		if _, err := fmt.Fprint(stream.w, data); err != nil {
			return false
		}
	}
	if stream.controller.Flush() != nil {
		return false
	}
	stream.wrote = time.Now()
	return true
}

func (stream *eventStream) report(seq uint64, id string, st status, final bool) bool {
	return stream.write(seq, object{"id": id, "status": st, "final": final}, nil)
}

func (s *Server) subscribe(w http.ResponseWriter, r *http.Request, c interop.Caller, q request, req interop.Request, initial interop.Task) {
	life := sse.NewLifetime(r.Context(), time.Time{})
	defer life.Close()
	ctx := life.Context()
	if q.Method == "tasks/resubscribe" && req.After > 0 && initial.AfterSeq > 0 &&
		(req.After > initial.AfterSeq || req.After == initial.AfterSeq && cycleDone(initial.Status)) {
		jsonResponse(w, reply(q.ID, nil, badState))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	stream := eventStream{w: w, controller: http.NewResponseController(w), life: life, id: q.ID}
	if !stream.flush("") {
		return
	}
	watch := interop.Request{Action: interop.Events, TaskID: req.TaskID, After: req.After}
	lastState := ""
	delay := 50 * time.Millisecond
	for life.Active() {
		out, err := s.backend.Execute(ctx, c, watch)
		if err != nil {
			stream.write(0, nil, rpcFailure(q.Method, err))
			return
		}
		t := out.Task
		if !sameTask(initial, t) {
			stream.write(0, nil, noTask)
			return
		}
		start := watch.After
		for i, e := range out.Events {
			if e.Seq <= watch.After {
				continue
			}
			watch.After = e.Seq
			// A final journal record becomes one atomic, replaceable artifact set
			// followed by its cursor-bearing status. Never expose stale challenges.
			if e.Status != "" && cycleDone(e.Status) {
				continue
			}
			phase := state(e.Status)
			if e.Status == "" {
				phase = "working"
			}
			st := status{State: phase}
			if e.Text != "" {
				msg := textMessage("agent", e.Text)
				st.Message = &msg
			}
			seq := e.Seq
			if !out.More && i == len(out.Events)-1 && cycleDone(t.Status) {
				seq = 0
			}
			if !stream.report(seq, t.ID, st, false) {
				return
			}
			lastState = phase
		}
		if out.More {
			if watch.After == start {
				stream.write(0, nil, internalFailure)
				return
			}
			continue
		}
		if cycleDone(t.Status) {
			s.finishStream(ctx, c, &stream, t, max(watch.After, t.AfterSeq))
			return
		}
		if phase := state(t.Status); phase != lastState && (lastState != "" || start == 0) {
			if !stream.report(0, t.ID, taskStatus(t), false) {
				return
			}
			lastState = phase
		}
		if time.Since(stream.wrote) > 10*time.Second {
			if _, err = s.backend.Execute(ctx, c, interop.Request{Action: interop.Check}); err != nil {
				stream.write(0, nil, rpcFailure(q.Method, err))
				return
			}
			if !stream.write(0, nil, nil) {
				return
			}
		}
		if watch.After != start {
			delay = 50 * time.Millisecond
		} else {
			delay = pollDelay(delay)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (s *Server) finishStream(ctx context.Context, c interop.Caller, stream *eventStream, t interop.Task, seq uint64) {
	if _, err := s.backend.Execute(ctx, c, interop.Request{Action: interop.Check}); err != nil {
		stream.write(0, nil, rpcFailure("tasks/resubscribe", err))
		return
	}
	// Artifact indexes and append:false make partial delivery replay-safe.
	// Only advance Last-Event-ID after the full set has left the server.
	for _, a := range taskArtifacts(t) {
		if !stream.write(0, object{"id": t.ID, "artifact": a}, nil) {
			return
		}
	}
	stream.report(seq, t.ID, taskStatus(t), true)
}
